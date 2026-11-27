//! What a community server keeps, and every change to it.
//!
//! Each change records its [`EventKind`] in `events` in the same
//! transaction, so an app catching up never misses one. Requests that
//! aren't allowed come back as [`Fail::Refused`] with a plain-words reason.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use rand::RngCore;
use selfchat_proto::community::{
    limits, Category, Channel, ChannelKind, CommunityErrorCode as Code, CommunityState,
    CommunitySummary, EventKind, Invite, InviteLink, Layout, LayoutCategory, LiveEvent, Member,
    Message, Reaction, Role,
};
use selfchat_proto::identity::IdentityId;
use sqlx::{Acquire, AnyConnection, AssertSqlSafe};

use crate::db::{meta, Db};
use crate::now;

/// Why a request didn't go ahead.
#[derive(Debug)]
pub enum Fail {
    /// Not allowed, not found, or not valid: tell the app why.
    Refused(Code, String),
    /// Something broke on the server.
    Server(anyhow::Error),
}

impl<E: Into<anyhow::Error>> From<E> for Fail {
    fn from(e: E) -> Self {
        Fail::Server(e.into())
    }
}

pub type Outcome<T> = Result<T, Fail>;

fn refuse<T>(code: Code, message: &str) -> Outcome<T> {
    Err(Fail::Refused(code, message.into()))
}

/// Milliseconds since the epoch.
pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// A new random id: 16 bytes, base64url.
pub fn new_id() -> String {
    let mut bytes = [0u8; 16];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    B64.encode(bytes)
}

/// An invite code: 10 letters and digits, easy to read out.
fn new_invite_code() -> String {
    const ALPHABET: &[u8] = b"abcdefghjkmnpqrstuvwxyz23456789";
    let mut bytes = [0u8; 10];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    bytes
        .iter()
        .map(|b| ALPHABET[*b as usize % ALPHABET.len()] as char)
        .collect()
}

/// A name, trimmed, that isn't empty or too long.
fn clean_name(name: &str, what: &str) -> Outcome<String> {
    let name = name.trim();
    if name.is_empty() {
        return refuse(Code::Invalid, &format!("The {what} needs a name."));
    }
    if name.chars().count() > limits::NAME {
        return refuse(Code::Invalid, &format!("That {what} name is too long."));
    }
    Ok(name.to_string())
}

fn clean_topic(text: &str) -> Outcome<String> {
    let text = text.trim();
    if text.chars().count() > limits::TOPIC {
        return refuse(Code::Invalid, "That's too long.");
    }
    Ok(text.to_string())
}

fn clean_message(text: &str) -> Outcome<String> {
    let text = text.trim_end();
    if text.trim().is_empty() {
        return refuse(Code::Invalid, "The message is empty.");
    }
    if text.chars().count() > limits::MESSAGE {
        return refuse(Code::Invalid, "That message is too long.");
    }
    Ok(text.to_string())
}

fn role_from(text: &str) -> Role {
    match text {
        "owner" => Role::Owner,
        "moderator" => Role::Moderator,
        _ => Role::Member,
    }
}

/// Owners and moderators look after channels, invites and members.
pub fn can_manage(role: Role) -> bool {
    matches!(role, Role::Owner | Role::Moderator)
}

fn kind_text(kind: ChannelKind) -> &'static str {
    match kind {
        ChannelKind::Text => "text",
        ChannelKind::Voice => "voice",
    }
}

fn kind_from(text: &str) -> ChannelKind {
    if text == "voice" {
        ChannelKind::Voice
    } else {
        ChannelKind::Text
    }
}

/// SQL put together from the column lists and numbered placeholders here,
/// never from anything a request sent: values always go in with `bind`.
fn sql(text: String) -> AssertSqlSafe<String> {
    AssertSqlSafe(text)
}

/// Records a change and returns it as the live event to send.
async fn record(conn: &mut AnyConnection, community: &str, event: EventKind) -> Outcome<LiveEvent> {
    let at = now_ms();
    let body = serde_json::to_string(&event)?;
    let (id,): (i64,) =
        sqlx::query_as("INSERT INTO events (community, at, body) VALUES ($1, $2, $3) RETURNING id")
            .bind(community)
            .bind(at)
            .bind(body)
            .fetch_one(&mut *conn)
            .await?;
    Ok(LiveEvent {
        id: id as u64,
        community: community.to_string(),
        at,
        event,
    })
}

/// An invite's community, uses, use limit, expiry and whether it was revoked.
type InviteState = (String, i64, Option<i64>, Option<i64>, i64);
/// An invite's code, maker, uses, use limit and expiry.
type InviteRow = (String, String, i64, Option<i64>, Option<i64>);

type ChannelRow = (String, String, String, String, String, Option<String>, i64);
const CHANNEL_COLUMNS: &str = "id, community, name, kind, topic, category, position";

fn channel_from(row: &ChannelRow) -> Channel {
    Channel {
        id: row.0.clone(),
        community: row.1.clone(),
        name: row.2.clone(),
        kind: kind_from(&row.3),
        topic: row.4.clone(),
    }
}

type MessageRow = (
    String,
    String,
    String,
    String,
    String,
    Option<String>,
    i64,
    Option<i64>,
);
const MESSAGE_COLUMNS: &str = "id, channel, author, text, nonce, reply_to, sent_at, edited_at";

impl Db {
    // Members and roles -------------------------------------------------------

    /// Your role in a community, if you're in it.
    pub async fn role(&self, community: &str, identity: &str) -> Outcome<Option<Role>> {
        let row: Option<(String,)> =
            sqlx::query_as("SELECT role FROM members WHERE community = $1 AND identity = $2")
                .bind(community)
                .bind(identity)
                .fetch_optional(self.pool())
                .await?;
        Ok(row.map(|(r,)| role_from(&r)))
    }

    /// Your role, or a refusal that doesn't say whether the community exists.
    pub async fn member_role(&self, community: &str, identity: &str) -> Outcome<Role> {
        match self.role(community, identity).await? {
            Some(role) => Ok(role),
            None => refuse(
                Code::NotFound,
                "There's no such community, or you're not in it.",
            ),
        }
    }

    async fn manager_role(&self, community: &str, identity: &str) -> Outcome<Role> {
        let role = self.member_role(community, identity).await?;
        if !can_manage(role) {
            return refuse(
                Code::NotAllowed,
                "Only the owner and moderators can do that.",
            );
        }
        Ok(role)
    }

    /// The communities on this server someone is in.
    pub async fn communities_of(&self, identity: &str) -> Outcome<Vec<String>> {
        let rows: Vec<(String,)> =
            sqlx::query_as("SELECT community FROM members WHERE identity = $1")
                .bind(identity)
                .fetch_all(self.pool())
                .await?;
        Ok(rows.into_iter().map(|(c,)| c).collect())
    }

    /// Everyone in a community, by identity.
    pub async fn member_ids(&self, community: &str) -> Outcome<Vec<String>> {
        let rows: Vec<(String,)> =
            sqlx::query_as("SELECT identity FROM members WHERE community = $1")
                .bind(community)
                .fetch_all(self.pool())
                .await?;
        Ok(rows.into_iter().map(|(i,)| i).collect())
    }

    // Communities ------------------------------------------------------------

    /// Uses up an owner token to create a community, with `owner` as its
    /// owner and one channel to start. Fails if the token was used, expired,
    /// or the key is taken.
    pub async fn create_community(
        &self,
        token: &str,
        key: &str,
        name: &str,
        owner: &str,
    ) -> Outcome<CommunitySummary> {
        if IdentityId::decode(key).is_none() {
            return refuse(Code::Invalid, "The community's key isn't valid.");
        }
        let name = clean_name(name, "community")?;
        let mut tx = self.pool().begin().await?;
        let conn = tx.acquire().await?;
        let taken = sqlx::query("UPDATE owner_tokens SET used_at = $1 WHERE token_hash = $2 AND used_at IS NULL AND expires_at > $1")
            .bind(now())
            .bind(crate::db::token_hash(token))
            .execute(&mut *conn)
            .await?;
        if taken.rows_affected() != 1 {
            return refuse(
                Code::Expired,
                "This owner link was already used or has expired. Make a new one on the server.",
            );
        }
        let exists: Option<(String,)> = sqlx::query_as("SELECT id FROM communities WHERE id = $1")
            .bind(key)
            .fetch_optional(&mut *conn)
            .await?;
        if exists.is_some() {
            return refuse(Code::Invalid, "A community with this key is already here.");
        }
        sqlx::query("INSERT INTO communities (id, name, description, owner, created_at) VALUES ($1, $2, '', $3, $4)")
            .bind(key)
            .bind(&name)
            .bind(owner)
            .bind(now())
            .execute(&mut *conn)
            .await?;
        sqlx::query("INSERT INTO members (community, identity, role, joined_at) VALUES ($1, $2, 'owner', $3)")
            .bind(key)
            .bind(owner)
            .bind(now())
            .execute(&mut *conn)
            .await?;
        sqlx::query("INSERT INTO channels (id, community, name, kind, topic, category, position) VALUES ($1, $2, 'general', 'text', '', NULL, 0)")
            .bind(new_id())
            .bind(key)
            .execute(&mut *conn)
            .await?;
        tx.commit().await?;
        self.summary(key).await
    }

    pub async fn summary(&self, community: &str) -> Outcome<CommunitySummary> {
        let row: Option<(String, String, String)> =
            sqlx::query_as("SELECT id, name, description FROM communities WHERE id = $1")
                .bind(community)
                .fetch_optional(self.pool())
                .await?;
        let Some((id, name, description)) = row else {
            return refuse(Code::NotFound, "There's no such community.");
        };
        let (members,): (i64,) =
            sqlx::query_as("SELECT COUNT(*) FROM members WHERE community = $1")
                .bind(community)
                .fetch_one(self.pool())
                .await?;
        Ok(CommunitySummary {
            id,
            name,
            description,
            members: members as u32,
        })
    }

    pub async fn my_communities(&self, identity: &str) -> Outcome<Vec<CommunitySummary>> {
        let mut out = vec![];
        for id in self.communities_of(identity).await? {
            out.push(self.summary(&id).await?);
        }
        Ok(out)
    }

    /// Everything about a community, for someone in it. `online` says who's
    /// connected right now.
    pub async fn snapshot(
        &self,
        community: &str,
        identity: &str,
        online: &(dyn Fn(&str) -> bool + Sync),
    ) -> Outcome<CommunityState> {
        let role = self.member_role(community, identity).await?;
        let summary = self.summary(community).await?;
        let rows: Vec<ChannelRow> = sqlx::query_as(sql(format!(
            "SELECT {CHANNEL_COLUMNS} FROM channels WHERE community = $1 ORDER BY position, id"
        )))
        .bind(community)
        .fetch_all(self.pool())
        .await?;
        let channels = rows.iter().map(channel_from).collect();
        let categories: Vec<(String, String, i64)> = sqlx::query_as(
            "SELECT id, name, position FROM categories WHERE community = $1 ORDER BY position, id",
        )
        .bind(community)
        .fetch_all(self.pool())
        .await?;
        let layout = layout_from(&rows, &categories);
        let categories = categories
            .into_iter()
            .map(|(id, name, _)| Category {
                id,
                community: community.to_string(),
                name,
            })
            .collect();
        let members: Vec<(String, String, i64)> =
            sqlx::query_as("SELECT identity, role, joined_at FROM members WHERE community = $1 ORDER BY joined_at, identity")
                .bind(community)
                .fetch_all(self.pool())
                .await?;
        let members = members
            .into_iter()
            .map(|(identity, role, joined_at)| Member {
                online: online(&identity),
                identity,
                role: role_from(&role),
                joined_at,
            })
            .collect();
        Ok(CommunityState {
            summary,
            channels,
            categories,
            layout,
            members,
            role,
            latest: self.latest_event().await?,
            // Who's in voice is filled in by whoever knows (`serve`).
            voice: Vec::new(),
        })
    }

    /// Change a community's name or description. Owner only.
    pub async fn update_community(
        &self,
        community: &str,
        by: &str,
        name: Option<&str>,
        description: Option<&str>,
    ) -> Outcome<LiveEvent> {
        if self.member_role(community, by).await? != Role::Owner {
            return refuse(Code::NotAllowed, "Only the owner can change the community.");
        }
        let name = name.map(|n| clean_name(n, "community")).transpose()?;
        let description = description.map(clean_topic).transpose()?;
        let mut tx = self.pool().begin().await?;
        let conn = tx.acquire().await?;
        if let Some(name) = &name {
            sqlx::query("UPDATE communities SET name = $1 WHERE id = $2")
                .bind(name)
                .bind(community)
                .execute(&mut *conn)
                .await?;
        }
        if let Some(description) = &description {
            sqlx::query("UPDATE communities SET description = $1 WHERE id = $2")
                .bind(description)
                .bind(community)
                .execute(&mut *conn)
                .await?;
        }
        let summary = summary_in(conn, community).await?;
        let event = record(conn, community, EventKind::CommunityUpdated { summary }).await?;
        tx.commit().await?;
        Ok(event)
    }

    // Invites, joining and leaving --------------------------------------------

    /// An invite's community, if the invite still works.
    async fn working_invite(&self, code: &str) -> Outcome<String> {
        let row: Option<InviteState> = sqlx::query_as(
            "SELECT community, uses, max_uses, expires_at, revoked FROM invites WHERE code = $1",
        )
        .bind(code.trim())
        .fetch_optional(self.pool())
        .await?;
        let Some((community, uses, max_uses, expires_at, revoked)) = row else {
            return refuse(Code::NotFound, "This invite doesn't exist.");
        };
        if revoked != 0
            || max_uses.is_some_and(|m| uses >= m)
            || expires_at.is_some_and(|e| e <= now())
        {
            return refuse(Code::Expired, "This invite has expired. Ask for a new one.");
        }
        Ok(community)
    }

    pub async fn preview_invite(&self, code: &str) -> Outcome<CommunitySummary> {
        let community = self.working_invite(code).await?;
        self.summary(&community).await
    }

    /// Makes an invite. Anyone in the community may.
    pub async fn create_invite(
        &self,
        community: &str,
        by: &str,
        max_uses: Option<u32>,
        expires_at: Option<i64>,
    ) -> Outcome<Invite> {
        self.member_role(community, by).await?;
        if max_uses == Some(0) || expires_at.is_some_and(|e| e <= now()) {
            return refuse(Code::Invalid, "That invite would never work.");
        }
        let code = new_invite_code();
        sqlx::query("INSERT INTO invites (code, community, made_by, uses, max_uses, expires_at, revoked, created_at) VALUES ($1, $2, $3, 0, $4, $5, 0, $6)")
            .bind(&code)
            .bind(community)
            .bind(by)
            .bind(max_uses.map(i64::from))
            .bind(expires_at)
            .bind(now())
            .execute(self.pool())
            .await?;
        Ok(Invite {
            link: self.invite_link(&code).await?,
            code,
            community: community.into(),
            by: by.into(),
            uses: 0,
            max_uses,
            expires_at,
        })
    }

    /// The invite link for a code: this server's key and relay, and the code.
    pub async fn invite_link(&self, code: &str) -> Outcome<String> {
        let server = self.meta(meta::SERVER_ID).await?.unwrap_or_default();
        Ok(InviteLink {
            v: 1,
            server,
            relay: self.meta(meta::RELAY).await?,
            code: code.into(),
        }
        .encode())
    }

    /// A community's invites that still work. Owners and moderators see
    /// all; others see their own.
    pub async fn invites(&self, community: &str, by: &str) -> Outcome<Vec<Invite>> {
        let role = self.member_role(community, by).await?;
        let rows: Vec<InviteRow> = sqlx::query_as(
            "SELECT code, made_by, uses, max_uses, expires_at FROM invites WHERE community = $1 AND revoked = 0 \
             AND (expires_at IS NULL OR expires_at > $2) AND (max_uses IS NULL OR uses < max_uses) ORDER BY created_at",
        )
        .bind(community)
        .bind(now())
        .fetch_all(self.pool())
        .await?;
        let mut out = vec![];
        for (code, made_by, uses, max_uses, expires_at) in rows {
            if !can_manage(role) && made_by != by {
                continue;
            }
            out.push(Invite {
                link: self.invite_link(&code).await?,
                code,
                community: community.into(),
                by: made_by,
                uses: uses as u32,
                max_uses: max_uses.map(|m| m as u32),
                expires_at,
            });
        }
        Ok(out)
    }

    /// Stops an invite working: its maker, or an owner or moderator.
    pub async fn revoke_invite(&self, community: &str, code: &str, by: &str) -> Outcome<()> {
        let role = self.member_role(community, by).await?;
        let made_by: Option<(String,)> =
            sqlx::query_as("SELECT made_by FROM invites WHERE code = $1 AND community = $2")
                .bind(code)
                .bind(community)
                .fetch_optional(self.pool())
                .await?;
        let Some((made_by,)) = made_by else {
            return refuse(Code::NotFound, "This invite doesn't exist.");
        };
        if made_by != by && !can_manage(role) {
            return refuse(
                Code::NotAllowed,
                "Only whoever made an invite, the owner and moderators can stop it.",
            );
        }
        sqlx::query("UPDATE invites SET revoked = 1 WHERE code = $1")
            .bind(code)
            .execute(self.pool())
            .await?;
        Ok(())
    }

    /// Joins with an invite. Joining a community you're in is harmless and
    /// doesn't use the invite up.
    pub async fn join(&self, code: &str, identity: &str) -> Outcome<(String, Option<LiveEvent>)> {
        // Already in it: opening the link again just opens the community,
        // even once the invite is used up.
        let invited: Option<(String,)> =
            sqlx::query_as("SELECT community FROM invites WHERE code = $1")
                .bind(code.trim())
                .fetch_optional(self.pool())
                .await?;
        if let Some((community,)) = invited {
            if self.role(&community, identity).await?.is_some() {
                return Ok((community, None));
            }
        }
        let community = self.working_invite(code).await?;
        let banned: Option<(i64,)> =
            sqlx::query_as("SELECT banned_at FROM bans WHERE community = $1 AND identity = $2")
                .bind(&community)
                .bind(identity)
                .fetch_optional(self.pool())
                .await?;
        if banned.is_some() {
            return refuse(Code::Banned, "You can't join this community.");
        }
        let mut tx = self.pool().begin().await?;
        let conn = tx.acquire().await?;
        // Counts the use only while the invite still has one left.
        let used = sqlx::query(
            "UPDATE invites SET uses = uses + 1 WHERE code = $1 AND revoked = 0 AND (max_uses IS NULL OR uses < max_uses) \
             AND (expires_at IS NULL OR expires_at > $2)",
        )
        .bind(code.trim())
        .bind(now())
        .execute(&mut *conn)
        .await?;
        if used.rows_affected() != 1 {
            return refuse(Code::Expired, "This invite has expired. Ask for a new one.");
        }
        let joined_at = now();
        sqlx::query("INSERT INTO members (community, identity, role, joined_at) VALUES ($1, $2, 'member', $3)")
            .bind(&community)
            .bind(identity)
            .bind(joined_at)
            .execute(&mut *conn)
            .await?;
        let member = Member {
            identity: identity.into(),
            role: Role::Member,
            joined_at,
            online: true,
        };
        let event = record(conn, &community, EventKind::MemberJoined { member }).await?;
        tx.commit().await?;
        Ok((community, Some(event)))
    }

    /// Leaves a community. The owner can't.
    pub async fn leave(&self, community: &str, identity: &str) -> Outcome<LiveEvent> {
        if self.member_role(community, identity).await? == Role::Owner {
            return refuse(Code::NotAllowed, "The owner can't leave their community.");
        }
        self.drop_member(community, identity).await
    }

    /// Removes someone, and with `ban` stops them joining again. Owners
    /// can remove anyone else; moderators can remove members.
    pub async fn remove(
        &self,
        community: &str,
        by: &str,
        identity: &str,
        ban: bool,
    ) -> Outcome<Option<LiveEvent>> {
        let my_role = self.manager_role(community, by).await?;
        if identity == by {
            return refuse(Code::Invalid, "You can't remove yourself. Leave instead.");
        }
        let their_role = self.role(community, identity).await?;
        if matches!(their_role, Some(Role::Owner))
            || (my_role == Role::Moderator && matches!(their_role, Some(Role::Moderator)))
        {
            return refuse(Code::NotAllowed, "You can't remove them.");
        }
        if ban {
            sqlx::query("INSERT INTO bans (community, identity, banned_at) VALUES ($1, $2, $3) ON CONFLICT (community, identity) DO NOTHING")
                .bind(community)
                .bind(identity)
                .bind(now())
                .execute(self.pool())
                .await?;
        }
        if their_role.is_none() {
            return Ok(None);
        }
        Ok(Some(self.drop_member(community, identity).await?))
    }

    pub async fn unban(&self, community: &str, by: &str, identity: &str) -> Outcome<()> {
        self.manager_role(community, by).await?;
        sqlx::query("DELETE FROM bans WHERE community = $1 AND identity = $2")
            .bind(community)
            .bind(identity)
            .execute(self.pool())
            .await?;
        Ok(())
    }

    async fn drop_member(&self, community: &str, identity: &str) -> Outcome<LiveEvent> {
        let mut tx = self.pool().begin().await?;
        let conn = tx.acquire().await?;
        sqlx::query("DELETE FROM members WHERE community = $1 AND identity = $2")
            .bind(community)
            .bind(identity)
            .execute(&mut *conn)
            .await?;
        let event = record(
            conn,
            community,
            EventKind::MemberLeft {
                identity: identity.into(),
            },
        )
        .await?;
        tx.commit().await?;
        Ok(event)
    }

    // Channels and categories -------------------------------------------------

    /// A channel's community, if the channel exists.
    pub async fn channel_community(&self, channel: &str) -> Outcome<String> {
        let row: Option<(String,)> = sqlx::query_as("SELECT community FROM channels WHERE id = $1")
            .bind(channel)
            .fetch_optional(self.pool())
            .await?;
        match row {
            Some((c,)) => Ok(c),
            None => refuse(Code::NotFound, "There's no such channel."),
        }
    }

    /// The channel and its community, for someone in it.
    pub async fn channel_for(&self, channel: &str, identity: &str) -> Outcome<(String, Role)> {
        let community = self.channel_community(channel).await?;
        match self.role(&community, identity).await? {
            Some(role) => Ok((community, role)),
            None => refuse(Code::NotFound, "There's no such channel."),
        }
    }

    /// A voice channel's community, for someone who may join it.
    pub async fn voice_channel_for(&self, channel: &str, identity: &str) -> Outcome<String> {
        let (community, _) = self.channel_for(channel, identity).await?;
        let row: Option<(String,)> = sqlx::query_as("SELECT kind FROM channels WHERE id = $1")
            .bind(channel)
            .fetch_optional(self.pool())
            .await?;
        match row {
            Some((kind,)) if kind_from(&kind) == ChannelKind::Voice => Ok(community),
            Some(_) => refuse(Code::Invalid, "That's a text channel, not a voice channel."),
            None => refuse(Code::NotFound, "There's no such channel."),
        }
    }

    pub async fn create_channel(
        &self,
        community: &str,
        by: &str,
        name: &str,
        kind: ChannelKind,
        category: Option<&str>,
    ) -> Outcome<(Channel, Vec<LiveEvent>)> {
        self.manager_role(community, by).await?;
        let name = clean_name(name, "channel")?;
        if let Some(category) = category {
            let found: Option<(String,)> =
                sqlx::query_as("SELECT id FROM categories WHERE id = $1 AND community = $2")
                    .bind(category)
                    .bind(community)
                    .fetch_optional(self.pool())
                    .await?;
            if found.is_none() {
                return refuse(Code::NotFound, "There's no such category.");
            }
        }
        let mut tx = self.pool().begin().await?;
        let conn = tx.acquire().await?;
        let (next,): (Option<i64>,) = match category {
            Some(c) => {
                sqlx::query_as("SELECT MAX(position) + 1 FROM channels WHERE category = $1")
                    .bind(c)
                    .fetch_one(&mut *conn)
                    .await?
            }
            None => sqlx::query_as(
                "SELECT MAX(position) + 1 FROM channels WHERE community = $1 AND category IS NULL",
            )
            .bind(community)
            .fetch_one(&mut *conn)
            .await?,
        };
        let channel = Channel {
            id: new_id(),
            community: community.into(),
            name,
            kind,
            topic: String::new(),
        };
        sqlx::query("INSERT INTO channels (id, community, name, kind, topic, category, position) VALUES ($1, $2, $3, $4, '', $5, $6)")
            .bind(&channel.id)
            .bind(community)
            .bind(&channel.name)
            .bind(kind_text(kind))
            .bind(category)
            .bind(next.unwrap_or(0))
            .execute(&mut *conn)
            .await?;
        let created = record(
            conn,
            community,
            EventKind::ChannelCreated {
                channel: channel.clone(),
            },
        )
        .await?;
        let layout = layout_in(conn, community).await?;
        let moved = record(conn, community, EventKind::LayoutChanged { layout }).await?;
        tx.commit().await?;
        Ok((channel, vec![created, moved]))
    }

    pub async fn update_channel(
        &self,
        channel: &str,
        by: &str,
        name: Option<&str>,
        topic: Option<&str>,
    ) -> Outcome<(Channel, LiveEvent)> {
        let (community, role) = self.channel_for(channel, by).await?;
        if !can_manage(role) {
            return refuse(
                Code::NotAllowed,
                "Only the owner and moderators can change channels.",
            );
        }
        let name = name.map(|n| clean_name(n, "channel")).transpose()?;
        let topic = topic.map(clean_topic).transpose()?;
        let mut tx = self.pool().begin().await?;
        let conn = tx.acquire().await?;
        if let Some(name) = &name {
            sqlx::query("UPDATE channels SET name = $1 WHERE id = $2")
                .bind(name)
                .bind(channel)
                .execute(&mut *conn)
                .await?;
        }
        if let Some(topic) = &topic {
            sqlx::query("UPDATE channels SET topic = $1 WHERE id = $2")
                .bind(topic)
                .bind(channel)
                .execute(&mut *conn)
                .await?;
        }
        let row: ChannelRow = sqlx::query_as(sql(format!(
            "SELECT {CHANNEL_COLUMNS} FROM channels WHERE id = $1"
        )))
        .bind(channel)
        .fetch_one(&mut *conn)
        .await?;
        let updated = channel_from(&row);
        let event = record(
            conn,
            &community,
            EventKind::ChannelUpdated {
                channel: updated.clone(),
            },
        )
        .await?;
        tx.commit().await?;
        Ok((updated, event))
    }

    pub async fn delete_channel(&self, channel: &str, by: &str) -> Outcome<Vec<LiveEvent>> {
        let (community, role) = self.channel_for(channel, by).await?;
        if !can_manage(role) {
            return refuse(
                Code::NotAllowed,
                "Only the owner and moderators can delete channels.",
            );
        }
        let mut tx = self.pool().begin().await?;
        let conn = tx.acquire().await?;
        sqlx::query(
            "DELETE FROM reactions WHERE message IN (SELECT id FROM messages WHERE channel = $1)",
        )
        .bind(channel)
        .execute(&mut *conn)
        .await?;
        sqlx::query("DELETE FROM messages WHERE channel = $1")
            .bind(channel)
            .execute(&mut *conn)
            .await?;
        sqlx::query("DELETE FROM channels WHERE id = $1")
            .bind(channel)
            .execute(&mut *conn)
            .await?;
        let deleted = record(
            conn,
            &community,
            EventKind::ChannelDeleted {
                channel: channel.into(),
            },
        )
        .await?;
        let layout = layout_in(conn, &community).await?;
        let moved = record(conn, &community, EventKind::LayoutChanged { layout }).await?;
        tx.commit().await?;
        Ok(vec![deleted, moved])
    }

    pub async fn create_category(
        &self,
        community: &str,
        by: &str,
        name: &str,
    ) -> Outcome<(Category, Vec<LiveEvent>)> {
        self.manager_role(community, by).await?;
        let name = clean_name(name, "category")?;
        let mut tx = self.pool().begin().await?;
        let conn = tx.acquire().await?;
        let (next,): (Option<i64>,) =
            sqlx::query_as("SELECT MAX(position) + 1 FROM categories WHERE community = $1")
                .bind(community)
                .fetch_one(&mut *conn)
                .await?;
        let category = Category {
            id: new_id(),
            community: community.into(),
            name,
        };
        sqlx::query(
            "INSERT INTO categories (id, community, name, position) VALUES ($1, $2, $3, $4)",
        )
        .bind(&category.id)
        .bind(community)
        .bind(&category.name)
        .bind(next.unwrap_or(0))
        .execute(&mut *conn)
        .await?;
        let created = record(
            conn,
            community,
            EventKind::CategoryCreated {
                category: category.clone(),
            },
        )
        .await?;
        let layout = layout_in(conn, community).await?;
        let moved = record(conn, community, EventKind::LayoutChanged { layout }).await?;
        tx.commit().await?;
        Ok((category, vec![created, moved]))
    }

    async fn category_community(&self, category: &str, by: &str) -> Outcome<String> {
        let row: Option<(String,)> =
            sqlx::query_as("SELECT community FROM categories WHERE id = $1")
                .bind(category)
                .fetch_optional(self.pool())
                .await?;
        let Some((community,)) = row else {
            return refuse(Code::NotFound, "There's no such category.");
        };
        self.manager_role(&community, by).await?;
        Ok(community)
    }

    pub async fn update_category(
        &self,
        category: &str,
        by: &str,
        name: &str,
    ) -> Outcome<(Category, LiveEvent)> {
        let community = self.category_community(category, by).await?;
        let name = clean_name(name, "category")?;
        let mut tx = self.pool().begin().await?;
        let conn = tx.acquire().await?;
        sqlx::query("UPDATE categories SET name = $1 WHERE id = $2")
            .bind(&name)
            .bind(category)
            .execute(&mut *conn)
            .await?;
        let updated = Category {
            id: category.into(),
            community: community.clone(),
            name,
        };
        let event = record(
            conn,
            &community,
            EventKind::CategoryUpdated {
                category: updated.clone(),
            },
        )
        .await?;
        tx.commit().await?;
        Ok((updated, event))
    }

    /// Deletes a category; its channels move to the end of those above
    /// every category.
    pub async fn delete_category(&self, category: &str, by: &str) -> Outcome<Vec<LiveEvent>> {
        let community = self.category_community(category, by).await?;
        let mut tx = self.pool().begin().await?;
        let conn = tx.acquire().await?;
        let (next,): (Option<i64>,) = sqlx::query_as(
            "SELECT MAX(position) + 1 FROM channels WHERE community = $1 AND category IS NULL",
        )
        .bind(&community)
        .fetch_one(&mut *conn)
        .await?;
        let moving: Vec<(String,)> =
            sqlx::query_as("SELECT id FROM channels WHERE category = $1 ORDER BY position, id")
                .bind(category)
                .fetch_all(&mut *conn)
                .await?;
        for (i, (id,)) in moving.iter().enumerate() {
            sqlx::query("UPDATE channels SET category = NULL, position = $1 WHERE id = $2")
                .bind(next.unwrap_or(0) + i as i64)
                .bind(id)
                .execute(&mut *conn)
                .await?;
        }
        sqlx::query("DELETE FROM categories WHERE id = $1")
            .bind(category)
            .execute(&mut *conn)
            .await?;
        let deleted = record(
            conn,
            &community,
            EventKind::CategoryDeleted {
                category: category.into(),
            },
        )
        .await?;
        let layout = layout_in(conn, &community).await?;
        let moved = record(conn, &community, EventKind::LayoutChanged { layout }).await?;
        tx.commit().await?;
        Ok(vec![deleted, moved])
    }

    /// Puts every channel and category in the order `layout` gives, in one
    /// step. It must hold each exactly once.
    pub async fn set_layout(
        &self,
        community: &str,
        by: &str,
        layout: &Layout,
    ) -> Outcome<LiveEvent> {
        self.manager_role(community, by).await?;
        let mut tx = self.pool().begin().await?;
        let conn = tx.acquire().await?;
        let channels: Vec<(String,)> =
            sqlx::query_as("SELECT id FROM channels WHERE community = $1")
                .bind(community)
                .fetch_all(&mut *conn)
                .await?;
        let categories: Vec<(String,)> =
            sqlx::query_as("SELECT id FROM categories WHERE community = $1")
                .bind(community)
                .fetch_all(&mut *conn)
                .await?;
        let channels: Vec<&str> = channels.iter().map(|(c,)| c.as_str()).collect();
        let categories: Vec<&str> = categories.iter().map(|(c,)| c.as_str()).collect();
        if !layout.is_arrangement_of(&channels, &categories) {
            return refuse(
                Code::Invalid,
                "The channel list changed meanwhile. Try again.",
            );
        }
        for (i, id) in layout.loose.iter().enumerate() {
            sqlx::query("UPDATE channels SET category = NULL, position = $1 WHERE id = $2")
                .bind(i as i64)
                .bind(id)
                .execute(&mut *conn)
                .await?;
        }
        for (k, category) in layout.categories.iter().enumerate() {
            sqlx::query("UPDATE categories SET position = $1 WHERE id = $2")
                .bind(k as i64)
                .bind(&category.id)
                .execute(&mut *conn)
                .await?;
            for (i, id) in category.channels.iter().enumerate() {
                sqlx::query("UPDATE channels SET category = $1, position = $2 WHERE id = $3")
                    .bind(&category.id)
                    .bind(i as i64)
                    .bind(id)
                    .execute(&mut *conn)
                    .await?;
            }
        }
        let layout = layout_in(conn, community).await?;
        let event = record(conn, community, EventKind::LayoutChanged { layout }).await?;
        tx.commit().await?;
        Ok(event)
    }

    // Messages ----------------------------------------------------------------

    /// A page of a channel's messages, newest first.
    pub async fn messages(
        &self,
        channel: &str,
        by: &str,
        before: Option<&str>,
        limit: u32,
    ) -> Outcome<(Vec<Message>, bool)> {
        self.channel_for(channel, by).await?;
        let limit = limit.clamp(1, limits::PAGE) as i64;
        let rows: Vec<MessageRow> = match before {
            Some(before) => {
                let at: Option<(i64,)> = sqlx::query_as("SELECT sent_at FROM messages WHERE id = $1 AND channel = $2")
                    .bind(before)
                    .bind(channel)
                    .fetch_optional(self.pool())
                    .await?;
                let Some((at,)) = at else {
                    return refuse(Code::NotFound, "There's no such message.");
                };
                sqlx::query_as(sql(format!(
                    "SELECT {MESSAGE_COLUMNS} FROM messages WHERE channel = $1 AND (sent_at < $2 OR (sent_at = $2 AND id < $3)) \
                     ORDER BY sent_at DESC, id DESC LIMIT $4"
                )))
                .bind(channel)
                .bind(at)
                .bind(before)
                .bind(limit + 1)
                .fetch_all(self.pool())
                .await?
            }
            None => sqlx::query_as(sql(format!("SELECT {MESSAGE_COLUMNS} FROM messages WHERE channel = $1 ORDER BY sent_at DESC, id DESC LIMIT $2")))
                .bind(channel)
                .bind(limit + 1)
                .fetch_all(self.pool())
                .await?,
        };
        let more = rows.len() as i64 > limit;
        let rows = &rows[..rows.len().min(limit as usize)];
        Ok((self.with_reactions(rows).await?, more))
    }

    async fn with_reactions(&self, rows: &[MessageRow]) -> Outcome<Vec<Message>> {
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let reactions: Vec<(String, String)> = sqlx::query_as(
                "SELECT emoji, identity FROM reactions WHERE message = $1 ORDER BY at, identity",
            )
            .bind(&row.0)
            .fetch_all(self.pool())
            .await?;
            out.push(message_from(row, group_reactions(reactions)));
        }
        Ok(out)
    }

    async fn message(&self, id: &str) -> Outcome<Message> {
        let row: Option<MessageRow> = sqlx::query_as(sql(format!(
            "SELECT {MESSAGE_COLUMNS} FROM messages WHERE id = $1"
        )))
        .bind(id)
        .fetch_optional(self.pool())
        .await?;
        let Some(row) = row else {
            return refuse(Code::NotFound, "There's no such message.");
        };
        Ok(self
            .with_reactions(std::slice::from_ref(&row))
            .await?
            .remove(0))
    }

    /// Posts a message. The same `nonce` from the same person in the same
    /// channel returns the message already posted, without a second event.
    pub async fn send(
        &self,
        channel: &str,
        by: &str,
        text: &str,
        nonce: &str,
        reply_to: Option<&str>,
    ) -> Outcome<(Message, Option<LiveEvent>)> {
        let (community, _) = self.channel_for(channel, by).await?;
        let text = clean_message(text)?;
        if nonce.is_empty() || nonce.len() > 64 {
            return refuse(Code::Invalid, "The message needs an id from the app.");
        }
        let already: Option<(String,)> = sqlx::query_as(
            "SELECT id FROM messages WHERE channel = $1 AND author = $2 AND nonce = $3",
        )
        .bind(channel)
        .bind(by)
        .bind(nonce)
        .fetch_optional(self.pool())
        .await?;
        if let Some((id,)) = already {
            return Ok((self.message(&id).await?, None));
        }
        if let Some(reply_to) = reply_to {
            let found: Option<(String,)> =
                sqlx::query_as("SELECT id FROM messages WHERE id = $1 AND channel = $2")
                    .bind(reply_to)
                    .bind(channel)
                    .fetch_optional(self.pool())
                    .await?;
            if found.is_none() {
                return refuse(Code::NotFound, "The message you're replying to is gone.");
            }
        }
        let message = Message {
            id: new_id(),
            channel: channel.into(),
            author: by.into(),
            text,
            nonce: nonce.into(),
            reply_to: reply_to.map(String::from),
            sent_at: now_ms(),
            edited_at: None,
            reactions: vec![],
        };
        let mut tx = self.pool().begin().await?;
        let conn = tx.acquire().await?;
        sqlx::query(sql(format!(
            "INSERT INTO messages ({MESSAGE_COLUMNS}) VALUES ($1, $2, $3, $4, $5, $6, $7, NULL)"
        )))
        .bind(&message.id)
        .bind(channel)
        .bind(by)
        .bind(&message.text)
        .bind(nonce)
        .bind(reply_to)
        .bind(message.sent_at)
        .execute(&mut *conn)
        .await?;
        let event = record(
            conn,
            &community,
            EventKind::MessageNew {
                message: message.clone(),
            },
        )
        .await?;
        tx.commit().await?;
        Ok((message, Some(event)))
    }

    /// Changes your own message.
    pub async fn edit(&self, id: &str, by: &str, text: &str) -> Outcome<(Message, LiveEvent)> {
        let message = self.message(id).await?;
        let (community, _) = self.channel_for(&message.channel, by).await?;
        if message.author != by {
            return refuse(Code::NotAllowed, "You can only change your own messages.");
        }
        let text = clean_message(text)?;
        let mut tx = self.pool().begin().await?;
        let conn = tx.acquire().await?;
        sqlx::query("UPDATE messages SET text = $1, edited_at = $2 WHERE id = $3")
            .bind(&text)
            .bind(now_ms())
            .bind(id)
            .execute(&mut *conn)
            .await?;
        let row: MessageRow = sqlx::query_as(sql(format!(
            "SELECT {MESSAGE_COLUMNS} FROM messages WHERE id = $1"
        )))
        .bind(id)
        .fetch_one(&mut *conn)
        .await?;
        let edited = message_from(&row, message.reactions);
        let event = record(
            conn,
            &community,
            EventKind::MessageEdited {
                message: edited.clone(),
            },
        )
        .await?;
        tx.commit().await?;
        Ok((edited, event))
    }

    /// Deletes your own message, or anyone's as owner or moderator.
    pub async fn delete_message(&self, id: &str, by: &str) -> Outcome<LiveEvent> {
        let message = self.message(id).await?;
        let (community, role) = self.channel_for(&message.channel, by).await?;
        if message.author != by && !can_manage(role) {
            return refuse(Code::NotAllowed, "You can only delete your own messages.");
        }
        let mut tx = self.pool().begin().await?;
        let conn = tx.acquire().await?;
        sqlx::query("DELETE FROM reactions WHERE message = $1")
            .bind(id)
            .execute(&mut *conn)
            .await?;
        sqlx::query("DELETE FROM messages WHERE id = $1")
            .bind(id)
            .execute(&mut *conn)
            .await?;
        let event = record(
            conn,
            &community,
            EventKind::MessageDeleted {
                channel: message.channel.clone(),
                message: id.into(),
            },
        )
        .await?;
        tx.commit().await?;
        Ok(event)
    }

    /// Adds or takes back a reaction. Doing what's already done changes
    /// nothing and sends no event.
    pub async fn react(
        &self,
        id: &str,
        by: &str,
        emoji: &str,
        on: bool,
    ) -> Outcome<Option<LiveEvent>> {
        let message = self.message(id).await?;
        let (community, _) = self.channel_for(&message.channel, by).await?;
        let emoji = emoji.trim();
        if emoji.is_empty() || emoji.chars().count() > limits::REACTION {
            return refuse(Code::Invalid, "That isn't a reaction.");
        }
        let mut tx = self.pool().begin().await?;
        let conn = tx.acquire().await?;
        let changed = if on {
            sqlx::query("INSERT INTO reactions (message, emoji, identity, at) VALUES ($1, $2, $3, $4) ON CONFLICT (message, emoji, identity) DO NOTHING")
                .bind(id)
                .bind(emoji)
                .bind(by)
                .bind(now_ms())
                .execute(&mut *conn)
                .await?
        } else {
            sqlx::query("DELETE FROM reactions WHERE message = $1 AND emoji = $2 AND identity = $3")
                .bind(id)
                .bind(emoji)
                .bind(by)
                .execute(&mut *conn)
                .await?
        };
        if changed.rows_affected() == 0 {
            return Ok(None);
        }
        let event = record(
            conn,
            &community,
            EventKind::Reaction {
                channel: message.channel.clone(),
                message: id.into(),
                emoji: emoji.into(),
                by: by.into(),
                on,
            },
        )
        .await?;
        tx.commit().await?;
        Ok(Some(event))
    }

    // Events ------------------------------------------------------------------

    /// The newest event number, 0 when there are none.
    pub async fn latest_event(&self) -> Outcome<u64> {
        let (id,): (Option<i64>,) = sqlx::query_as("SELECT MAX(id) FROM events")
            .fetch_one(self.pool())
            .await?;
        Ok(id.unwrap_or(0) as u64)
    }

    /// Events after `after` in these communities, oldest first, at most `limit`.
    pub async fn events_after(
        &self,
        after: u64,
        communities: &[String],
        limit: u32,
    ) -> Outcome<Vec<LiveEvent>> {
        if communities.is_empty() {
            return Ok(vec![]);
        }
        let marks: Vec<String> = (0..communities.len())
            .map(|i| format!("${}", i + 3))
            .collect();
        let sql = format!("SELECT id, community, at, body FROM events WHERE id > $1 AND community IN ({}) ORDER BY id LIMIT $2", marks.join(", "));
        let mut query = sqlx::query_as::<_, (i64, String, i64, String)>(AssertSqlSafe(sql))
            .bind(after as i64)
            .bind(limit as i64);
        for c in communities {
            query = query.bind(c);
        }
        let rows = query.fetch_all(self.pool()).await?;
        Ok(rows
            .into_iter()
            .map(|(id, community, at, body)| LiveEvent {
                id: id as u64,
                community,
                at,
                event: serde_json::from_str(&body).unwrap_or(EventKind::Unknown),
            })
            .collect())
    }

    /// How many communities and members the server holds, for `status`.
    pub async fn counts(&self) -> Outcome<(i64, i64)> {
        let (communities,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM communities")
            .fetch_one(self.pool())
            .await?;
        let (members,): (i64,) = sqlx::query_as("SELECT COUNT(DISTINCT identity) FROM members")
            .fetch_one(self.pool())
            .await?;
        Ok((communities, members))
    }
}

fn message_from(row: &MessageRow, reactions: Vec<Reaction>) -> Message {
    Message {
        id: row.0.clone(),
        channel: row.1.clone(),
        author: row.2.clone(),
        text: row.3.clone(),
        nonce: row.4.clone(),
        reply_to: row.5.clone(),
        sent_at: row.6,
        edited_at: row.7,
        reactions,
    }
}

/// Reactions grouped by emoji, in the order each emoji first appeared.
fn group_reactions(rows: Vec<(String, String)>) -> Vec<Reaction> {
    let mut out: Vec<Reaction> = vec![];
    for (emoji, identity) in rows {
        match out.iter_mut().find(|r| r.emoji == emoji) {
            Some(r) => r.by.push(identity),
            None => out.push(Reaction {
                emoji,
                by: vec![identity],
            }),
        }
    }
    out
}

fn layout_from(channels: &[ChannelRow], categories: &[(String, String, i64)]) -> Layout {
    let in_order = |category: Option<&str>| {
        let mut list: Vec<&ChannelRow> = channels
            .iter()
            .filter(|c| c.5.as_deref() == category)
            .collect();
        list.sort_by(|a, b| (a.6, &a.0).cmp(&(b.6, &b.0)));
        list.into_iter().map(|c| c.0.clone()).collect::<Vec<_>>()
    };
    Layout {
        loose: in_order(None),
        categories: categories
            .iter()
            .map(|(id, _, _)| LayoutCategory {
                id: id.clone(),
                channels: in_order(Some(id)),
            })
            .collect(),
    }
}

async fn layout_in(conn: &mut AnyConnection, community: &str) -> Outcome<Layout> {
    let channels: Vec<ChannelRow> = sqlx::query_as(sql(format!(
        "SELECT {CHANNEL_COLUMNS} FROM channels WHERE community = $1"
    )))
    .bind(community)
    .fetch_all(&mut *conn)
    .await?;
    let categories: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT id, name, position FROM categories WHERE community = $1 ORDER BY position, id",
    )
    .bind(community)
    .fetch_all(&mut *conn)
    .await?;
    Ok(layout_from(&channels, &categories))
}

async fn summary_in(conn: &mut AnyConnection, community: &str) -> Outcome<CommunitySummary> {
    let (id, name, description): (String, String, String) =
        sqlx::query_as("SELECT id, name, description FROM communities WHERE id = $1")
            .bind(community)
            .fetch_one(&mut *conn)
            .await?;
    let (members,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM members WHERE community = $1")
        .bind(community)
        .fetch_one(&mut *conn)
        .await?;
    Ok(CommunitySummary {
        id,
        name,
        description,
        members: members as u32,
    })
}
