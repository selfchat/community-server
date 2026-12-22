//! Roles, what they let people do in channels and categories, and reports.
//! Who may do what is decided in [`crate::access`].

use std::collections::BTreeSet;

use selfchat_proto::community::{
    limits, valid_role_color, Category, Channel, CommunityErrorCode as Code, CommunityRole,
    EventKind, LiveEvent, ModeratorAction, OverrideTarget, Permission, PermissionOverride, Report,
    EVERYONE,
};
use selfchat_proto::dm::ShownStatus;
use sqlx::{Acquire, AnyConnection};

use super::moderation::log;
use super::{
    channel_from, clean_name, clean_topic, lock_community, new_id, one_member_in, record, refuse,
    role_in, sql, ChannelRow, Outcome, CHANNEL_COLUMNS,
};
use crate::access::{self, require, Access, At};
use crate::db::Db;
use crate::now;

/// How someone shows, to fill in members in events.
pub type Shows<'a> = &'a (dyn Fn(&str) -> ShownStatus + Sync);

/// A role's colour ([`valid_role_color`]); none or `""` for no colour.
fn clean_color(color: Option<&str>) -> Outcome<Option<String>> {
    match color.map(str::trim) {
        None | Some("") => Ok(None),
        Some(c) => {
            let c = c.to_ascii_lowercase();
            if valid_role_color(&c) {
                Ok(Some(c))
            } else {
                refuse(Code::Invalid, "That isn't a colour a role can have.")
            }
        }
    }
}

/// Permissions without repeats or unknown ones, in order.
fn clean_permissions(list: &[Permission]) -> Vec<Permission> {
    let set: BTreeSet<Permission> = list
        .iter()
        .copied()
        .filter(|p| *p != Permission::Unknown)
        .collect();
    set.into_iter().collect()
}

/// Refuses if `wanted` gives anything `mine` doesn't have: nobody hands out
/// more than they can do themselves.
pub(super) fn only_mine(wanted: &[Permission], mine: &BTreeSet<Permission>) -> Outcome<()> {
    if wanted.iter().all(|p| mine.contains(p)) {
        Ok(())
    } else {
        refuse(
            Code::NotAllowed,
            "You can't give something you can't do yourself.",
        )
    }
}

/// A role, refusing if it isn't in the community.
pub(super) fn role_of<'a>(me: &'a Access, role: &str) -> Outcome<&'a CommunityRole> {
    match me.all.iter().find(|r| r.id == role) {
        Some(r) => Ok(r),
        None => refuse(Code::NotFound, "There's no such role."),
    }
}

/// Refuses unless the role is below `me` (everyone always is).
pub(super) fn below(me: &Access, role: &CommunityRole) -> Outcome<()> {
    if role.id == EVERYONE || role.position < me.rank() {
        Ok(())
    } else {
        refuse(
            Code::NotAllowed,
            "You can only change roles below your own.",
        )
    }
}

/// Records the community's roles as they are now.
async fn roles_changed(conn: &mut AnyConnection, community: &str) -> Outcome<LiveEvent> {
    let roles = access::roles_in(conn, community).await?;
    record(conn, community, EventKind::RolesChanged { roles }).await
}

/// Keeps the old three-tier role on the member row up to date, for apps
/// from before roles and for the owner check.
async fn sync_tier(conn: &mut AnyConnection, community: &str, identity: &str) -> Outcome<()> {
    let them = access::access_in(conn, community, identity).await?;
    if them.owner {
        return Ok(());
    }
    let tier = match them.tier() {
        selfchat_proto::community::Role::Moderator => "moderator",
        _ => "member",
    };
    sqlx::query("UPDATE members SET role = $1 WHERE community = $2 AND identity = $3")
        .bind(tier)
        .bind(community)
        .bind(identity)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// Everyone in the community with this role.
async fn holders(conn: &mut AnyConnection, community: &str, role: &str) -> Outcome<Vec<String>> {
    let rows: Vec<(String,)> =
        sqlx::query_as("SELECT identity FROM member_roles WHERE community = $1 AND role = $2")
            .bind(community)
            .bind(role)
            .fetch_all(&mut *conn)
            .await?;
    Ok(rows.into_iter().map(|(i,)| i).collect())
}

/// Each of these members as they are now, as events.
async fn members_changed(
    conn: &mut AnyConnection,
    community: &str,
    who: &[String],
    shows: Shows<'_>,
) -> Outcome<Vec<LiveEvent>> {
    let mut events = vec![];
    for identity in who {
        sync_tier(conn, community, identity).await?;
        if let Some(member) = one_member_in(conn, community, identity, shows(identity)).await? {
            events.push(record(conn, community, EventKind::MemberUpdated { member }).await?);
        }
    }
    Ok(events)
}

/// A report's columns.
type ReportRow = (
    String,
    String,
    String,
    String,
    Option<String>,
    Option<String>,
    String,
    String,
    i64,
);
const REPORT_COLUMNS: &str =
    "id, community, reporter, identity, message, channel, text, reason, at";

fn report_from(
    (id, community, by, identity, message, channel, text, reason, at): ReportRow,
) -> Report {
    Report {
        id,
        community,
        by,
        identity,
        message,
        channel,
        text,
        reason,
        at,
    }
}

impl Db {
    // Roles -------------------------------------------------------------------

    /// Makes a role just above everyone, with your permissions at most.
    pub async fn create_role(
        &self,
        community: &str,
        by: &str,
        name: &str,
        color: Option<&str>,
        permissions: &[Permission],
    ) -> Outcome<(CommunityRole, LiveEvent)> {
        let name = clean_name(name, "role")?;
        let color = clean_color(color)?;
        let permissions = clean_permissions(permissions);
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, community).await?;
        let (me, mine) = require(
            conn,
            community,
            by,
            At::Community,
            Permission::ManageRoles,
            "You can't make roles here.",
        )
        .await?;
        only_mine(&permissions, &mine)?;
        if me.all.len() > limits::ROLES {
            return refuse(Code::Invalid, "This community has as many roles as it can.");
        }
        sqlx::query(
            "UPDATE roles SET position = position + 1 WHERE community = $1 AND position >= 1",
        )
        .bind(community)
        .execute(&mut *conn)
        .await?;
        let role = CommunityRole {
            id: new_id(),
            name,
            color,
            position: 1,
            listed: false,
            permissions,
        };
        sqlx::query("INSERT INTO roles (community, id, name, color, position, listed, permissions) VALUES ($1, $2, $3, $4, 1, 0, $5)")
            .bind(community)
            .bind(&role.id)
            .bind(&role.name)
            .bind(&role.color)
            .bind(serde_json::to_string(&role.permissions)?)
            .execute(&mut *conn)
            .await?;
        let action = ModeratorAction::RoleCreated {
            role: role.name.clone(),
        };
        log(conn, community, by, action).await?;
        let event = roles_changed(conn, community).await?;
        tx.commit().await?;
        Ok((role, event))
    }

    /// Changes a role below your own; `None` leaves a field as it is.
    #[allow(clippy::too_many_arguments)]
    pub async fn update_role(
        &self,
        community: &str,
        role: &str,
        by: &str,
        name: Option<&str>,
        color: Option<&str>,
        listed: Option<bool>,
        permissions: Option<&[Permission]>,
        shows: Shows<'_>,
    ) -> Outcome<(CommunityRole, Vec<LiveEvent>)> {
        let name = name.map(|n| clean_name(n, "role")).transpose()?;
        let color = color.map(|c| clean_color(Some(c))).transpose()?;
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, community).await?;
        let (me, mine) = require(
            conn,
            community,
            by,
            At::Community,
            Permission::ManageRoles,
            "You can't change roles here.",
        )
        .await?;
        let was = role_of(&me, role)?;
        let mut updated = was.clone();
        below(&me, &updated)?;
        if role == EVERYONE
            && (name.is_some()
                || color.as_ref().is_some_and(Option::is_some)
                || listed == Some(true))
        {
            return refuse(
                Code::Invalid,
                "Everyone can't be renamed, coloured or listed apart.",
            );
        }
        if let Some(name) = name {
            updated.name = name;
        }
        if let Some(color) = color {
            updated.color = color;
        }
        if let Some(listed) = listed {
            updated.listed = listed;
        }
        if let Some(permissions) = permissions {
            let permissions = clean_permissions(permissions);
            let added: Vec<Permission> = permissions
                .iter()
                .copied()
                .filter(|p| !updated.permissions.contains(p))
                .collect();
            only_mine(&added, &mine)?;
            updated.permissions = permissions;
        }
        sqlx::query("UPDATE roles SET name = $1, color = $2, listed = $3, permissions = $4 WHERE community = $5 AND id = $6")
            .bind(&updated.name)
            .bind(&updated.color)
            .bind(updated.listed as i64)
            .bind(serde_json::to_string(&updated.permissions)?)
            .bind(community)
            .bind(role)
            .execute(&mut *conn)
            .await?;
        if updated != *was {
            let action = ModeratorAction::RoleChanged {
                role: updated.name.clone(),
            };
            log(conn, community, by, action).await?;
        }
        let mut events = vec![roles_changed(conn, community).await?];
        // What a role lets people do decides whether they're shown as
        // moderators to apps from before roles.
        if permissions.is_some() && role != EVERYONE {
            let who = holders(conn, community, role).await?;
            events.extend(members_changed(conn, community, &who, shows).await?);
        }
        tx.commit().await?;
        Ok((updated, events))
    }

    /// Deletes a role below your own; whoever had it loses it.
    pub async fn delete_role(
        &self,
        community: &str,
        role: &str,
        by: &str,
        shows: Shows<'_>,
    ) -> Outcome<Vec<LiveEvent>> {
        if role == EVERYONE {
            return refuse(Code::Invalid, "Everyone can't be deleted.");
        }
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, community).await?;
        let (me, _) = require(
            conn,
            community,
            by,
            At::Community,
            Permission::ManageRoles,
            "You can't delete roles here.",
        )
        .await?;
        let found = role_of(&me, role)?;
        below(&me, found)?;
        let who = holders(conn, community, role).await?;
        let action = ModeratorAction::RoleDeleted {
            role: found.name.clone(),
        };
        log(conn, community, by, action).await?;
        sqlx::query("DELETE FROM member_roles WHERE community = $1 AND role = $2")
            .bind(community)
            .bind(role)
            .execute(&mut *conn)
            .await?;
        sqlx::query("DELETE FROM roles WHERE community = $1 AND id = $2")
            .bind(community)
            .bind(role)
            .execute(&mut *conn)
            .await?;
        let mut events = vec![roles_changed(conn, community).await?];
        events.extend(members_changed(conn, community, &who, shows).await?);
        tx.commit().await?;
        Ok(events)
    }

    /// Puts the roles in this order, highest first. Roles at or above your
    /// own keep their places.
    pub async fn set_role_order(
        &self,
        community: &str,
        by: &str,
        order: &[String],
    ) -> Outcome<LiveEvent> {
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, community).await?;
        let (me, _) = require(
            conn,
            community,
            by,
            At::Community,
            Permission::ManageRoles,
            "You can't move roles here.",
        )
        .await?;
        let old: Vec<&CommunityRole> = me.all.iter().filter(|r| r.id != EVERYONE).collect();
        let same = old.len() == order.len()
            && old.iter().all(|r| order.contains(&r.id))
            && order.iter().collect::<BTreeSet<_>>().len() == order.len();
        if !same {
            return refuse(Code::Invalid, "The roles changed meanwhile. Try again.");
        }
        let rank = me.rank();
        for (i, role) in old.iter().enumerate() {
            if role.position >= rank && order[i] != role.id {
                return refuse(
                    Code::NotAllowed,
                    "Roles at or above your own have to stay where they are.",
                );
            }
        }
        let n = order.len() as i64;
        for (i, id) in order.iter().enumerate() {
            sqlx::query("UPDATE roles SET position = $1 WHERE community = $2 AND id = $3")
                .bind(n - i as i64)
                .bind(community)
                .bind(id)
                .execute(&mut *conn)
                .await?;
        }
        let event = roles_changed(conn, community).await?;
        tx.commit().await?;
        Ok(event)
    }

    /// Gives someone exactly these roles. Only roles below your own can
    /// be given or taken.
    pub async fn set_member_roles(
        &self,
        community: &str,
        by: &str,
        identity: &str,
        roles: &[String],
        shows: Shows<'_>,
    ) -> Outcome<LiveEvent> {
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, community).await?;
        let (me, _) = require(
            conn,
            community,
            by,
            At::Community,
            Permission::ManageRoles,
            "You can't give roles here.",
        )
        .await?;
        if role_in(conn, community, identity).await?.is_none() {
            return refuse(Code::NotFound, "They aren't in this community.");
        }
        let wanted: BTreeSet<&str> = roles
            .iter()
            .map(String::as_str)
            .filter(|r| *r != EVERYONE)
            .collect();
        let had: Vec<String> = access::member_roles_in(conn, community, identity).await?;
        let had: BTreeSet<&str> = had.iter().map(String::as_str).collect();
        for changed in wanted.symmetric_difference(&had) {
            // A role deleted meanwhile can still be taken away.
            if let Some(role) = me.all.iter().find(|r| r.id == *changed) {
                below(&me, role)?;
            } else if wanted.contains(changed) {
                return refuse(Code::NotFound, "There's no such role.");
            }
        }
        for gone in had.difference(&wanted) {
            sqlx::query(
                "DELETE FROM member_roles WHERE community = $1 AND identity = $2 AND role = $3",
            )
            .bind(community)
            .bind(identity)
            .bind(*gone)
            .execute(&mut *conn)
            .await?;
        }
        for added in wanted.difference(&had) {
            sqlx::query("INSERT INTO member_roles (community, identity, role) VALUES ($1, $2, $3)")
                .bind(community)
                .bind(identity)
                .bind(*added)
                .execute(&mut *conn)
                .await?;
        }
        let named = |ids: Vec<&&str>| -> Vec<String> {
            let name = |id: &&str| me.all.iter().find(|r| r.id == *id).map(|r| r.name.clone());
            ids.into_iter().filter_map(name).collect()
        };
        let added = named(wanted.difference(&had).collect());
        let removed = named(had.difference(&wanted).collect());
        if !added.is_empty() || !removed.is_empty() {
            let action = ModeratorAction::RolesGiven {
                identity: identity.into(),
                name: String::new(),
                added,
                removed,
            };
            log(conn, community, by, action).await?;
        }
        let mut events = members_changed(conn, community, &[identity.to_string()], shows).await?;
        tx.commit().await?;
        match events.pop() {
            Some(event) => Ok(event),
            None => refuse(Code::NotFound, "They aren't in this community."),
        }
    }

    // Overrides ---------------------------------------------------------------

    /// Sets what a role or member may do differently in a channel or
    /// category. A channel that followed its category starts from the
    /// category's overrides and stops following it.
    pub async fn set_override(
        &self,
        place: &str,
        by: &str,
        who: &OverrideTarget,
        allow: &[Permission],
        deny: &[Permission],
    ) -> Outcome<LiveEvent> {
        let allow = clean_permissions(allow);
        let deny = clean_permissions(deny);
        if allow.iter().chain(&deny).any(|p| !p.per_channel()) {
            return refuse(Code::Invalid, "That can't be changed per channel.");
        }
        if allow.iter().any(|p| deny.contains(p)) {
            return refuse(
                Code::Invalid,
                "Something can't be both allowed and taken away.",
            );
        }
        let channel: Option<(String, Option<String>, String, i64)> = sqlx::query_as(
            "SELECT community, category, overrides, follows_category FROM channels WHERE id = $1",
        )
        .bind(place)
        .fetch_optional(self.pool())
        .await?;
        let category: Option<(String, String)> = match channel {
            Some(_) => None,
            None => {
                sqlx::query_as("SELECT community, overrides FROM categories WHERE id = $1")
                    .bind(place)
                    .fetch_optional(self.pool())
                    .await?
            }
        };
        let community = match (&channel, &category) {
            (Some((c, ..)), _) | (None, Some((c, _))) => c.clone(),
            (None, None) => return refuse(Code::NotFound, "There's no such channel or category."),
        };
        let at = if channel.is_some() {
            At::Channel(place)
        } else {
            At::Category(place)
        };

        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, &community).await?;
        let (me, here) = require(
            conn,
            &community,
            by,
            at,
            Permission::ManageChannels,
            "You can't change who can do what here.",
        )
        .await?;
        only_mine(&allow, &here)?;
        only_mine(&deny, &here)?;
        match who {
            OverrideTarget::Role { id } => below(&me, role_of(&me, id)?)?,
            OverrideTarget::Member { identity } => {
                if role_in(conn, &community, identity).await?.is_none() {
                    return refuse(Code::NotFound, "They aren't in this community.");
                }
            }
        }
        // Read again inside the lock: someone may have changed them meanwhile.
        let mut overrides = if channel.is_some() {
            let (category, own, follows): (Option<String>, String, i64) = sqlx::query_as(
                "SELECT category, overrides, follows_category FROM channels WHERE id = $1",
            )
            .bind(place)
            .fetch_one(&mut *conn)
            .await?;
            match category {
                Some(category) if follows != 0 => {
                    let (o,): (String,) =
                        sqlx::query_as("SELECT overrides FROM categories WHERE id = $1")
                            .bind(category)
                            .fetch_one(&mut *conn)
                            .await?;
                    access::overrides_from(&o)
                }
                _ => access::overrides_from(&own),
            }
        } else {
            let (o,): (String,) = sqlx::query_as("SELECT overrides FROM categories WHERE id = $1")
                .bind(place)
                .fetch_one(&mut *conn)
                .await?;
            access::overrides_from(&o)
        };
        overrides.retain(|o| &o.who != who);
        if !allow.is_empty() || !deny.is_empty() {
            overrides.push(PermissionOverride {
                who: who.clone(),
                allow,
                deny,
            });
        }
        overrides.sort_by(|a, b| a.who.cmp(&b.who));
        let json = serde_json::to_string(&overrides)?;
        let event = if channel.is_some() {
            sqlx::query("UPDATE channels SET overrides = $1, follows_category = 0 WHERE id = $2")
                .bind(&json)
                .bind(place)
                .execute(&mut *conn)
                .await?;
            let channel = channel_in(conn, place).await?;
            record(conn, &community, EventKind::ChannelUpdated { channel }).await?
        } else {
            sqlx::query("UPDATE categories SET overrides = $1 WHERE id = $2")
                .bind(&json)
                .bind(place)
                .execute(&mut *conn)
                .await?;
            let (name,): (String,) = sqlx::query_as("SELECT name FROM categories WHERE id = $1")
                .bind(place)
                .fetch_one(&mut *conn)
                .await?;
            let category = Category {
                id: place.into(),
                community: community.clone(),
                name,
                overrides,
            };
            record(conn, &community, EventKind::CategoryUpdated { category }).await?
        };
        tx.commit().await?;
        Ok(event)
    }

    /// Makes a channel follow its category's overrides (dropping its own),
    /// or keep a copy of them as its own.
    pub async fn follow_category(&self, channel: &str, by: &str, on: bool) -> Outcome<LiveEvent> {
        let community = self.channel_community(channel).await?;
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, &community).await?;
        require(
            conn,
            &community,
            by,
            At::Channel(channel),
            Permission::ManageChannels,
            "You can't change who can do what here.",
        )
        .await?;
        let (category, follows): (Option<String>, i64) =
            sqlx::query_as("SELECT category, follows_category FROM channels WHERE id = $1")
                .bind(channel)
                .fetch_one(&mut *conn)
                .await?;
        if on {
            sqlx::query("UPDATE channels SET overrides = '[]', follows_category = 1 WHERE id = $1")
                .bind(channel)
                .execute(&mut *conn)
                .await?;
        } else if follows != 0 {
            let copied = match category {
                Some(category) => {
                    let (o,): (String,) =
                        sqlx::query_as("SELECT overrides FROM categories WHERE id = $1")
                            .bind(category)
                            .fetch_one(&mut *conn)
                            .await?;
                    o
                }
                None => "[]".into(),
            };
            sqlx::query("UPDATE channels SET overrides = $1, follows_category = 0 WHERE id = $2")
                .bind(copied)
                .bind(channel)
                .execute(&mut *conn)
                .await?;
        }
        let updated = channel_in(conn, channel).await?;
        let event = record(
            conn,
            &community,
            EventKind::ChannelUpdated { channel: updated },
        )
        .await?;
        tx.commit().await?;
        Ok(event)
    }

    // Reports -----------------------------------------------------------------

    /// Reports a message or a person to the community's moderators.
    pub async fn report(
        &self,
        community: &str,
        by: &str,
        message: Option<&str>,
        identity: Option<&str>,
        reason: &str,
    ) -> Outcome<LiveEvent> {
        let reason = clean_topic(reason)?;
        let mut conn = self.pool().acquire().await?;
        let conn = &mut *conn;
        let me = access::access_in(conn, community, by).await?;
        let (identity, message, channel, text) = match (message, identity) {
            (Some(message), _) => {
                let row: Option<(String, String, String)> = sqlx::query_as(
                    "SELECT m.author, m.channel, m.text FROM messages m JOIN channels c ON c.id = m.channel \
                     WHERE m.id = $1 AND c.community = $2",
                )
                .bind(message)
                .bind(community)
                .fetch_optional(&mut *conn)
                .await?;
                let Some((author, channel, text)) = row else {
                    return refuse(Code::NotFound, "There's no such message.");
                };
                // Only what you can see can be reported.
                me.at(conn, community, At::Channel(&channel)).await?;
                (author, Some(message.to_string()), Some(channel), text)
            }
            (None, Some(identity)) => {
                if role_in(conn, community, identity).await?.is_none() {
                    return refuse(Code::NotFound, "They aren't in this community.");
                }
                (identity.to_string(), None, None, String::new())
            }
            (None, None) => return refuse(Code::Invalid, "Say what you're reporting."),
        };
        if identity == by {
            return refuse(Code::Invalid, "You can't report yourself.");
        }
        let report = Report {
            id: new_id(),
            community: community.into(),
            by: by.into(),
            identity,
            message,
            channel,
            text,
            reason,
            at: now(),
        };
        let mut tx = conn.begin().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, community).await?;
        sqlx::query(sql(format!(
            "INSERT INTO reports ({REPORT_COLUMNS}) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)"
        )))
        .bind(&report.id)
        .bind(&report.community)
        .bind(&report.by)
        .bind(&report.identity)
        .bind(&report.message)
        .bind(&report.channel)
        .bind(&report.text)
        .bind(&report.reason)
        .bind(report.at)
        .execute(&mut *conn)
        .await?;
        let event = record(conn, community, EventKind::ReportFiled { report }).await?;
        tx.commit().await?;
        Ok(event)
    }

    /// Open reports, newest first, for people who may manage messages.
    pub async fn reports(&self, community: &str, by: &str) -> Outcome<Vec<Report>> {
        let mut conn = self.pool().acquire().await?;
        require(
            &mut conn,
            community,
            by,
            At::Community,
            Permission::ManageMessages,
            "You can't see reports here.",
        )
        .await?;
        let rows: Vec<ReportRow> = sqlx::query_as(sql(format!(
            "SELECT {REPORT_COLUMNS} FROM reports WHERE community = $1 AND closed_at IS NULL ORDER BY at DESC, id LIMIT 200"
        )))
        .bind(community)
        .fetch_all(&mut *conn)
        .await?;
        Ok(rows.into_iter().map(report_from).collect())
    }

    /// Marks a report dealt with.
    pub async fn close_report(&self, report: &str, by: &str) -> Outcome<Option<LiveEvent>> {
        let row: Option<(String,)> = sqlx::query_as("SELECT community FROM reports WHERE id = $1")
            .bind(report)
            .fetch_optional(self.pool())
            .await?;
        let Some((community,)) = row else {
            return refuse(Code::NotFound, "There's no such report.");
        };
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, &community).await?;
        require(
            conn,
            &community,
            by,
            At::Community,
            Permission::ManageMessages,
            "You can't close reports here.",
        )
        .await?;
        let closed = sqlx::query(
            "UPDATE reports SET closed_at = $1, closed_by = $2 WHERE id = $3 AND closed_at IS NULL",
        )
        .bind(now())
        .bind(by)
        .bind(report)
        .execute(&mut *conn)
        .await?;
        // Closed twice at once: one event.
        let event = if closed.rows_affected() == 1 {
            Some(
                record(
                    conn,
                    &community,
                    EventKind::ReportClosed {
                        report: report.into(),
                    },
                )
                .await?,
            )
        } else {
            None
        };
        tx.commit().await?;
        Ok(event)
    }
}

/// A channel as it is now.
pub(super) async fn channel_in(conn: &mut AnyConnection, channel: &str) -> Outcome<Channel> {
    let row: ChannelRow = sqlx::query_as(sql(format!(
        "SELECT {CHANNEL_COLUMNS} FROM channels WHERE id = $1"
    )))
    .bind(channel)
    .fetch_one(&mut *conn)
    .await?;
    Ok(channel_from(&row))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use selfchat_proto::community::Role;
    use selfchat_proto::identity::DeviceKey;

    use super::super::Fail;
    use super::*;

    const OWNER: &str = "owner";

    /// A community with Bob and Carol in it, and its first channel.
    async fn setup() -> (tempfile::TempDir, Db, String, String) {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(None, dir.path()).await.unwrap();
        let token = db.new_owner_token(Duration::from_secs(60)).await.unwrap();
        let key = DeviceKey::generate().public().encode();
        let community = db
            .create_community(&token, &key, "Book club", OWNER)
            .await
            .unwrap()
            .id;
        let code = db
            .create_invite(&community, OWNER, None, None)
            .await
            .unwrap()
            .code;
        db.join(&code, "bob", ShownStatus::ONLINE).await.unwrap();
        db.join(&code, "carol", ShownStatus::ONLINE).await.unwrap();
        let channel = db
            .snapshot(&community, OWNER, &|_| ShownStatus::OFFLINE)
            .await
            .unwrap()
            .channels[0]
            .id
            .clone();
        (dir, db, community, channel)
    }

    fn refused<T: std::fmt::Debug>(outcome: Outcome<T>) -> Code {
        match outcome {
            Err(Fail::Refused(code, _)) => code,
            other => panic!("expected a refusal, got {other:?}"),
        }
    }

    const NOBODY: Shows = &|_| ShownStatus::OFFLINE;

    #[tokio::test]
    async fn a_new_community_has_everyone_and_moderators() {
        let (_dir, db, community, _) = setup().await;
        let state = db
            .snapshot(&community, "bob", &|_| ShownStatus::OFFLINE)
            .await
            .unwrap();
        let ids: Vec<&str> = state.roles.iter().map(|r| r.id.as_str()).collect();
        assert_eq!(ids, ["moderators", EVERYONE], "highest first");
        assert_eq!(state.owner, OWNER);
    }

    #[tokio::test]
    async fn moderators_remove_members_but_not_the_owner_or_each_other() {
        let (_dir, db, community, _) = setup().await;
        assert_eq!(
            refused(db.remove(&community, "bob", "carol", false).await),
            Code::NotAllowed
        );
        let event = db
            .set_member_roles(&community, OWNER, "bob", &["moderators".into()], NOBODY)
            .await
            .unwrap();
        assert!(
            matches!(&event.event, EventKind::MemberUpdated { member } if member.role == Role::Moderator)
        );
        assert_eq!(
            refused(db.remove(&community, "bob", OWNER, false).await),
            Code::NotAllowed
        );
        db.set_member_roles(&community, OWNER, "carol", &["moderators".into()], NOBODY)
            .await
            .unwrap();
        assert_eq!(
            refused(db.remove(&community, "bob", "carol", false).await),
            Code::NotAllowed,
            "an equal"
        );
        db.set_member_roles(&community, OWNER, "carol", &[], NOBODY)
            .await
            .unwrap();
        db.remove(&community, "bob", "carol", false).await.unwrap();
    }

    #[tokio::test]
    async fn nobody_hands_out_more_than_they_have_or_roles_above_them() {
        let (_dir, db, community, _) = setup().await;
        let (helpers, _) = db
            .create_role(
                &community,
                OWNER,
                "Helpers",
                Some("sky"),
                &[Permission::ManageRoles, Permission::ManageMessages],
            )
            .await
            .unwrap();
        assert_eq!(
            refused(
                db.create_role(&community, OWNER, "Odd", Some("reddish"), &[])
                    .await
            ),
            Code::Invalid
        );
        db.set_member_roles(
            &community,
            OWNER,
            "bob",
            std::slice::from_ref(&helpers.id),
            NOBODY,
        )
        .await
        .unwrap();

        // Bob can't give what he can't do.
        assert_eq!(
            refused(
                db.create_role(
                    &community,
                    "bob",
                    "Bouncers",
                    None,
                    &[Permission::BanMembers]
                )
                .await
            ),
            Code::NotAllowed
        );
        let (greeters, _) = db
            .create_role(
                &community,
                "bob",
                "Greeters",
                None,
                &[Permission::ManageMessages],
            )
            .await
            .unwrap();
        // Nor his own role, or one above it.
        assert_eq!(
            refused(
                db.set_member_roles(
                    &community,
                    "bob",
                    "carol",
                    std::slice::from_ref(&helpers.id),
                    NOBODY
                )
                .await
            ),
            Code::NotAllowed
        );
        assert_eq!(
            refused(
                db.set_member_roles(&community, "bob", "carol", &["moderators".into()], NOBODY)
                    .await
            ),
            Code::NotAllowed
        );
        db.set_member_roles(
            &community,
            "bob",
            "carol",
            std::slice::from_ref(&greeters.id),
            NOBODY,
        )
        .await
        .unwrap();

        // Roles at or above his own keep their places.
        let state = db
            .snapshot(&community, OWNER, &|_| ShownStatus::OFFLINE)
            .await
            .unwrap();
        let mut order: Vec<String> = state
            .roles
            .iter()
            .filter(|r| r.id != EVERYONE)
            .map(|r| r.id.clone())
            .collect();
        order.reverse();
        assert_eq!(
            refused(db.set_role_order(&community, "bob", &order).await),
            Code::NotAllowed
        );
        db.set_role_order(&community, OWNER, &order).await.unwrap();

        // Deleting a role takes it away.
        db.delete_role(&community, &greeters.id, OWNER, NOBODY)
            .await
            .unwrap();
        let state = db
            .snapshot(&community, OWNER, &|_| ShownStatus::OFFLINE)
            .await
            .unwrap();
        let carol = state
            .members
            .iter()
            .find(|m| m.identity == "carol")
            .unwrap();
        assert!(carol.roles.is_empty());
        assert_eq!(
            refused(db.delete_role(&community, EVERYONE, OWNER, NOBODY).await),
            Code::Invalid
        );
    }

    #[tokio::test]
    async fn channel_limits_and_private_creation() {
        use selfchat_proto::community::ChannelKind;
        let (_dir, db, community, channel) = setup().await;
        let (role, _) = db
            .create_role(&community, OWNER, "Readers", None, &[])
            .await
            .unwrap();
        db.set_member_roles(
            &community,
            OWNER,
            "carol",
            std::slice::from_ref(&role.id),
            NOBODY,
        )
        .await
        .unwrap();
        let (category, _) = db
            .create_category(&community, OWNER, "Books")
            .await
            .unwrap();
        let (private, _) = db
            .create_channel_with_roles(
                &community,
                OWNER,
                "reading",
                ChannelKind::Text,
                Some(&category.id),
                Some(&[role.id]),
            )
            .await
            .unwrap();
        assert!(!private.follows_category);
        assert!(db
            .send(&private.id, "bob", "Hello", "b", None, &[], &[])
            .await
            .is_err());
        db.send(&private.id, "carol", "Hello", "c", None, &[], &[])
            .await
            .unwrap();
        assert!(db
            .set_channel_limit(&channel, "bob", ChannelKind::Text, 10)
            .await
            .is_err());
        assert!(db
            .set_channel_limit(&channel, OWNER, ChannelKind::Voice, 96)
            .await
            .is_err());
        db.set_channel_limit(&channel, OWNER, ChannelKind::Text, 30)
            .await
            .unwrap();
        db.send(&channel, "bob", "First", "first", None, &[], &[])
            .await
            .unwrap();
        assert!(db
            .send(&channel, "bob", "First", "first", None, &[], &[])
            .await
            .unwrap()
            .1
            .is_none());
        assert_eq!(
            refused(
                db.send(&channel, "bob", "Second", "second", None, &[], &[])
                    .await
            ),
            Code::TooMany
        );
        db.send(&channel, "carol", "Hello", "third", None, &[], &[])
            .await
            .unwrap();
        let (voice, _) = db
            .create_channel(
                &community,
                OWNER,
                "Lounge",
                ChannelKind::Voice,
                Some(&category.id),
            )
            .await
            .unwrap();
        assert!(db
            .set_channel_limit(&voice.id, OWNER, ChannelKind::Voice, 511)
            .await
            .is_err());
        assert_eq!(
            db.set_channel_limit(&voice.id, OWNER, ChannelKind::Voice, 128)
                .await
                .unwrap()
                .0
                .voice_kbps,
            Some(128)
        );
        assert!(db
            .delete_category_with_channels(
                &category.id,
                OWNER,
                Some(std::slice::from_ref(&private.id))
            )
            .await
            .is_err());
        assert!(db.channel_community(&private.id).await.is_ok());
        db.delete_category_with_channels(
            &category.id,
            OWNER,
            Some(&[private.id.clone(), voice.id.clone()]),
        )
        .await
        .unwrap();
        assert!(db.channel_community(&private.id).await.is_err());
        assert!(db.channel_community(&voice.id).await.is_err());
    }

    #[tokio::test]
    async fn a_channel_only_a_role_can_see() {
        let (_dir, db, community, channel) = setup().await;
        let (club, _) = db
            .create_role(&community, OWNER, "Inner circle", None, &[])
            .await
            .unwrap();
        db.set_member_roles(
            &community,
            OWNER,
            "carol",
            std::slice::from_ref(&club.id),
            NOBODY,
        )
        .await
        .unwrap();
        let everyone = OverrideTarget::Role {
            id: EVERYONE.into(),
        };
        let club_target = OverrideTarget::Role {
            id: club.id.clone(),
        };
        db.set_override(&channel, OWNER, &everyone, &[], &[Permission::ViewChannel])
            .await
            .unwrap();
        db.set_override(
            &channel,
            OWNER,
            &club_target,
            &[Permission::ViewChannel],
            &[],
        )
        .await
        .unwrap();

        let bob = db
            .snapshot(&community, "bob", &|_| ShownStatus::OFFLINE)
            .await
            .unwrap();
        assert!(
            bob.channels.iter().all(|c| c.id != channel),
            "hidden from Bob"
        );
        assert_eq!(
            refused(db.send(&channel, "bob", "hi", "n1", None, &[], &[]).await),
            Code::NotFound
        );
        let carol = db
            .snapshot(&community, "carol", &|_| ShownStatus::OFFLINE)
            .await
            .unwrap();
        let seen = carol.channels.iter().find(|c| c.id == channel).unwrap();
        assert!(!seen.follows_category);
        db.send(&channel, "carol", "hi", "n2", None, &[], &[])
            .await
            .unwrap();

        // Nobody without Manage channels changes it.
        assert_eq!(
            refused(
                db.set_override(
                    &channel,
                    "carol",
                    &everyone,
                    &[Permission::ViewChannel],
                    &[]
                )
                .await
            ),
            Code::NotAllowed
        );
        // Taking the overrides away shows it again.
        db.set_override(&channel, OWNER, &everyone, &[], &[])
            .await
            .unwrap();
        assert!(db
            .visible_channels(&community, "bob")
            .await
            .unwrap()
            .contains(&channel));
    }

    #[tokio::test]
    async fn reports_reach_moderators_and_close() {
        let (_dir, db, community, channel) = setup().await;
        let (message, _) = db
            .send(&channel, "carol", "rude words", "n1", None, &[], &[])
            .await
            .unwrap();
        let event = db
            .report(&community, "bob", Some(&message.id), None, "Not kind")
            .await
            .unwrap();
        let EventKind::ReportFiled { report } = event.event else {
            panic!("a report")
        };
        assert_eq!(
            (report.identity.as_str(), report.text.as_str()),
            ("carol", "rude words")
        );
        assert_eq!(
            refused(
                db.report(&community, "carol", Some(&message.id), None, "")
                    .await
            ),
            Code::Invalid
        );

        assert_eq!(
            refused(db.reports(&community, "bob").await),
            Code::NotAllowed
        );
        db.set_member_roles(&community, OWNER, "bob", &["moderators".into()], NOBODY)
            .await
            .unwrap();
        let open = db.reports(&community, "bob").await.unwrap();
        assert_eq!(open.len(), 1);
        assert!(db.close_report(&report.id, "bob").await.unwrap().is_some());
        assert!(
            db.close_report(&report.id, OWNER).await.unwrap().is_none(),
            "closed once"
        );
        assert!(db.reports(&community, OWNER).await.unwrap().is_empty());
    }
}
