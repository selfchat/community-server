//! Who's banned, what moderators did, and deleting a community.

use std::collections::HashMap;

use selfchat_proto::community::{
    limits, Ban, CommunityErrorCode as Code, EventKind, LiveEvent, LogEntry, ModeratorAction,
    Permission,
};
use sqlx::{Acquire, AnyConnection};

use super::{lock_community, now_ms, profile_in, record, refuse, Outcome};
use crate::access::{self, require, At};
use crate::db::Db;

/// Entries a community's moderator log keeps: the oldest go after that.
const LOG_KEPT: i64 = 10_000;
/// Bans in one answer: the newest.
const BANS_SHOWN: i64 = 1000;

/// Writes down what a moderator did, in the same transaction as doing it.
/// The caller holds the community's lock, so numbers never repeat.
pub(super) async fn log(
    conn: &mut AnyConnection,
    community: &str,
    by: &str,
    action: ModeratorAction,
) -> Outcome<()> {
    let (last,): (Option<i64>,) =
        sqlx::query_as("SELECT MAX(id) FROM moderator_log WHERE community = $1")
            .bind(community)
            .fetch_one(&mut *conn)
            .await?;
    let id = last.unwrap_or(0) + 1;
    sqlx::query(
        "INSERT INTO moderator_log (community, id, moderator, at, action) VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(community)
    .bind(id)
    .bind(by)
    .bind(now_ms())
    .bind(serde_json::to_string(&action)?)
    .execute(&mut *conn)
    .await?;
    sqlx::query("DELETE FROM moderator_log WHERE community = $1 AND id <= $2")
        .bind(community)
        .bind(id - LOG_KEPT)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// Names by identity, each looked up once.
#[derive(Default)]
struct Names(HashMap<String, String>);

impl Names {
    async fn of(&mut self, conn: &mut AnyConnection, identity: &str) -> Outcome<String> {
        if let Some(name) = self.0.get(identity) {
            return Ok(name.clone());
        }
        let (name, _) = profile_in(conn, identity).await?;
        self.0.insert(identity.into(), name.clone());
        Ok(name)
    }
}

impl Db {
    /// Everyone banned from a community, newest first.
    pub async fn bans(&self, community: &str, by: &str) -> Outcome<Vec<Ban>> {
        let mut conn = self.pool().acquire().await?;
        require(
            &mut conn,
            community,
            by,
            At::Community,
            Permission::BanMembers,
            "You can't see who's banned here.",
        )
        .await?;
        let rows: Vec<(String, Option<String>, i64)> = sqlx::query_as(
            "SELECT identity, banned_by, banned_at FROM bans WHERE community = $1 ORDER BY banned_at DESC, identity LIMIT $2",
        )
        .bind(community)
        .bind(BANS_SHOWN)
        .fetch_all(&mut *conn)
        .await?;
        let mut names = Names::default();
        let mut bans = Vec::with_capacity(rows.len());
        for (identity, banned_by, at) in rows {
            bans.push(Ban {
                name: names.of(&mut conn, &identity).await?,
                by_name: match &banned_by {
                    Some(by) => names.of(&mut conn, by).await?,
                    None => String::new(),
                },
                identity,
                by: banned_by,
                at,
            });
        }
        Ok(bans)
    }

    /// What moderators did, newest first: a page older than `before`, and
    /// whether there's more. Channels the reader can't see are left out.
    pub async fn moderator_log(
        &self,
        community: &str,
        by: &str,
        before: Option<u64>,
        limit: u32,
    ) -> Outcome<(Vec<LogEntry>, bool)> {
        let mut conn = self.pool().acquire().await?;
        require(
            &mut conn,
            community,
            by,
            At::Community,
            Permission::ManageMessages,
            "You can't see the moderator log here.",
        )
        .await?;
        let visible = access::visible_channels_in(&mut conn, community, by).await?;
        let limit = limit.clamp(1, limits::PAGE) as i64;
        let before = before.map_or(i64::MAX, |b| i64::try_from(b).unwrap_or(i64::MAX));
        let rows: Vec<(i64, String, i64, String)> = sqlx::query_as(
            "SELECT id, moderator, at, action FROM moderator_log WHERE community = $1 AND id < $2 ORDER BY id DESC LIMIT $3",
        )
        .bind(community)
        .bind(before)
        .bind(limit + 1)
        .fetch_all(&mut *conn)
        .await?;
        let more = rows.len() as i64 > limit;
        let mut names = Names::default();
        let mut entries = Vec::with_capacity(rows.len());
        for (id, moderator, at, action) in rows.into_iter().take(limit as usize) {
            let mut action = serde_json::from_str(&action).unwrap_or(ModeratorAction::Unknown);
            match &mut action {
                ModeratorAction::MemberRemoved { identity, name }
                | ModeratorAction::MemberBanned { identity, name }
                | ModeratorAction::MemberUnbanned { identity, name }
                | ModeratorAction::RolesGiven { identity, name, .. } => {
                    *name = names.of(&mut conn, identity).await?;
                }
                ModeratorAction::MessageDeleted {
                    identity,
                    name,
                    channel,
                } => {
                    *name = names.of(&mut conn, identity).await?;
                    if channel.as_ref().is_some_and(|c| !visible.contains(c)) {
                        *channel = None;
                    }
                }
                _ => {}
            }
            entries.push(LogEntry {
                id: id as u64,
                by_name: names.of(&mut conn, &moderator).await?,
                by: moderator,
                at,
                action,
            });
        }
        Ok((entries, more))
    }

    /// Deletes a community and everything in it. Only its owner may.
    /// Returns the files it had, to delete, and the event to send.
    pub async fn delete_community(
        &self,
        community: &str,
        by: &str,
    ) -> Outcome<(Vec<String>, LiveEvent)> {
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, community).await?;
        let me = access::access_in(conn, community, by).await?;
        if !me.owner {
            return refuse(Code::NotAllowed, "Only the owner can delete a community.");
        }
        let files: Vec<(String,)> = sqlx::query_as(
            "SELECT id FROM files WHERE community = $1 UNION SELECT file FROM emoji WHERE community = $1 UNION SELECT file FROM community_pictures WHERE community = $1",
        )
        .bind(community)
        .fetch_all(&mut *conn)
        .await?;
        // Everything else refers to the community and goes with it.
        sqlx::query("DELETE FROM communities WHERE id = $1")
            .bind(community)
            .execute(&mut *conn)
            .await?;
        sqlx::query("DELETE FROM events WHERE community = $1")
            .bind(community)
            .execute(&mut *conn)
            .await?;
        // The one thing that stays: that it was deleted, with a number like
        // any other event, so the newest number never goes down.
        let event = record(conn, community, EventKind::CommunityDeleted).await?;
        tx.commit().await?;
        Ok((files.into_iter().map(|(id,)| id).collect(), event))
    }

    /// Whether someone may see which version this server runs: they're
    /// allowed to in at least one community here.
    pub async fn may_see_version(&self, identity: &str) -> Outcome<bool> {
        for community in self.communities_of(identity).await? {
            match self.community_permissions(&community, identity).await {
                Ok(set) if set.contains(&Permission::SeeServerVersion) => return Ok(true),
                Ok(_) | Err(super::Fail::Refused(..)) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(false)
    }
}
