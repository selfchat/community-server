//! What a community server keeps, and every change to it.
//!
//! Each change records its [`EventKind`] in `events` in the same
//! transaction, so an app catching up never misses one. Requests that
//! aren't allowed come back as [`Fail::Refused`] with a plain-words reason.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use rand::RngCore;
use selfchat_proto::community::{
    limits, Category, Channel, ChannelKind, CommunityErrorCode as Code, CommunityFile,
    CommunityState, CommunitySummary, EventKind, Invite, InviteLink, Layout, LayoutCategory,
    LiveEvent, Member, Message, ModeratorAction, Permission, Pinned, Reaction, Role,
};
use selfchat_proto::dm::{Embed, PresenceState, ShownStatus};
use selfchat_proto::identity::IdentityId;
use sqlx::{Acquire, AnyConnection, AssertSqlSafe};

use crate::access::{self, need, require, At};

mod devices;
mod emoji;
mod moderation;
mod pictures;
mod roles;
mod search;
use crate::db::{meta, Db};
use crate::now;
pub use roles::Shows;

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

/// A voice channel someone may join: see [`Db::voice_channel_for`].
pub struct VoiceSeat {
    pub community: String,
    /// The most people at once, if the channel has a limit.
    pub limit: Option<usize>,
    /// They may join even when it's full.
    pub when_full: bool,
}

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

/// The PostgreSQL lock held from numbering an event to saving it.
const EVENTS_LOCK: i64 = 0x73656c66_65766e74;

/// Records a change and returns it as the live event to send.
async fn record(conn: &mut AnyConnection, community: &str, event: EventKind) -> Outcome<LiveEvent> {
    let at = now_ms();
    let preview_message = match &event {
        EventKind::MessagePreview { message, .. } => Some(message.as_str()),
        EventKind::MessageEdited { message } | EventKind::MessagePinned { message }
            if message.embed.is_some() =>
        {
            Some(message.id.as_str())
        }
        _ => None,
    };
    let body = serde_json::to_string(&event)?;
    // Apps catch up with every event after the last number they saw, in all
    // their communities, so numbers must appear in order across the server.
    // SQLite has one writer. In PostgreSQL, changes to two communities could
    // save 6 before 5: from here until they're saved, they go one by one.
    // Always taken after the communities' own locks.
    if conn.backend_name() == "PostgreSQL" {
        sqlx::query("SELECT pg_advisory_xact_lock($1)::text")
            .bind(EVENTS_LOCK)
            .execute(&mut *conn)
            .await?;
    }
    let (id,): (i64,) =
        sqlx::query_as("INSERT INTO events (community, at, body, preview_message) VALUES ($1, $2, $3, $4) RETURNING id")
            .bind(community)
            .bind(at)
            .bind(body)
            .bind(preview_message)
            .fetch_one(&mut *conn)
            .await?;
    Ok(LiveEvent {
        id: id as u64,
        community: community.to_string(),
        at,
        event,
    })
}

/// Takes this community's lock for the rest of the transaction: the first
/// statement of every change to a community. It's a write, so another
/// change to the same community waits here (a row lock in PostgreSQL, the
/// one writer in SQLite) until this one commits, and everything it reads
/// afterwards is what the last change left. That makes each change
/// read-decide-write in one step, and numbers a community's events in the
/// order they commit.
async fn lock_community(conn: &mut AnyConnection, community: &str) -> Outcome<()> {
    let locked = sqlx::query("UPDATE communities SET name = name WHERE id = $1")
        .bind(community)
        .execute(&mut *conn)
        .await?;
    if locked.rows_affected() != 1 {
        return refuse(Code::NotFound, "There's no such community.");
    }
    Ok(())
}

/// [`Db::role`], inside a transaction.
async fn role_in(
    conn: &mut AnyConnection,
    community: &str,
    identity: &str,
) -> Outcome<Option<Role>> {
    let row: Option<(String,)> =
        sqlx::query_as("SELECT role FROM members WHERE community = $1 AND identity = $2")
            .bind(community)
            .bind(identity)
            .fetch_optional(&mut *conn)
            .await?;
    Ok(row.map(|(r,)| role_from(&r)))
}

/// [`Db::member_role`], inside a transaction.
async fn member_in(conn: &mut AnyConnection, community: &str, identity: &str) -> Outcome<Role> {
    match role_in(conn, community, identity).await? {
        Some(role) => Ok(role),
        None => refuse(
            Code::NotFound,
            "There's no such community, or you're not in it.",
        ),
    }
}

async fn delete_channel_in(
    conn: &mut AnyConnection,
    community: &str,
    channel: &str,
) -> Outcome<LiveEvent> {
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
    record(
        conn,
        community,
        EventKind::ChannelDeleted {
            channel: channel.into(),
        },
    )
    .await
}

/// Check the channel still exists and the caller may manage it.
async fn channel_manager_in(
    conn: &mut AnyConnection,
    community: &str,
    channel: &str,
    by: &str,
    what: &str,
) -> Outcome<()> {
    require(
        conn,
        community,
        by,
        At::Channel(channel),
        Permission::ManageChannels,
        &format!("You can't {what} this channel."),
    )
    .await?;
    Ok(())
}

/// A message's reactions, inside a transaction.
async fn reactions_in(conn: &mut AnyConnection, message: &str) -> Outcome<Vec<Reaction>> {
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT emoji, identity FROM reactions WHERE message = $1 ORDER BY at, identity",
    )
    .bind(message)
    .fetch_all(&mut *conn)
    .await?;
    Ok(group_reactions(rows))
}

/// A message's files, in order, inside a transaction.
async fn files_in(conn: &mut AnyConnection, message: &str) -> Outcome<Vec<CommunityFile>> {
    let rows: Vec<FileRow> = sqlx::query_as(sql(format!(
        "SELECT {FILE_COLUMNS} FROM files WHERE message = $1 ORDER BY position"
    )))
    .bind(message)
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows.iter().map(file_from).collect())
}

/// An invite's community, uses, use limit, expiry and whether it was revoked.
type InviteState = (String, i64, Option<i64>, Option<i64>, i64);
/// An invite's code, maker, uses, use limit and expiry.
type InviteRow = (String, String, i64, Option<i64>, Option<i64>);
/// identity, role, joined_at, and their profile's name and colour if set.
type MemberRow = (String, String, i64, Option<String>, Option<String>);

/// A member as the protocol has them; `roles` the community's roles.
async fn member_from(
    conn: &mut AnyConnection,
    community: &str,
    (identity, role, joined_at, name, name_color): MemberRow,
    shown: ShownStatus,
    roles: &[selfchat_proto::community::CommunityRole],
) -> Outcome<Member> {
    let theirs = access::member_roles_in(conn, community, &identity).await?;
    let owner = role_from(&role) == Role::Owner;
    let set = selfchat_proto::community::permissions(
        selfchat_proto::community::Who {
            identity: &identity,
            owner,
            roles: &theirs,
        },
        roles,
        selfchat_proto::community::Place::community(),
    );
    Ok(Member {
        role: access::tier(owner, &set),
        identity,
        joined_at,
        online: shown.state != PresenceState::Offline,
        status: Some(shown),
        name: name.unwrap_or_default(),
        name_color: name_color.filter(|c| !c.is_empty()),
        roles: theirs,
    })
}

/// One member, as they are now, if they're in the community.
async fn one_member_in(
    conn: &mut AnyConnection,
    community: &str,
    identity: &str,
    shown: ShownStatus,
) -> Outcome<Option<Member>> {
    let row: Option<MemberRow> = sqlx::query_as(
        "SELECT m.identity, m.role, m.joined_at, p.name, p.name_color FROM members m          LEFT JOIN profiles p ON p.identity = m.identity WHERE m.community = $1 AND m.identity = $2",
    )
    .bind(community)
    .bind(identity)
    .fetch_optional(&mut *conn)
    .await?;
    let Some(row) = row else { return Ok(None) };
    let roles = access::roles_in(conn, community).await?;
    Ok(Some(
        member_from(conn, community, row, shown, &roles).await?,
    ))
}

/// Someone's name and name colour, as they set them.
async fn profile_in(conn: &mut AnyConnection, identity: &str) -> Outcome<(String, Option<String>)> {
    let row: Option<(String, Option<String>)> =
        sqlx::query_as("SELECT name, name_color FROM profiles WHERE identity = $1")
            .bind(identity)
            .fetch_optional(&mut *conn)
            .await?;
    Ok(row
        .map(|(name, color)| (name, color.filter(|c| !c.is_empty())))
        .unwrap_or_default())
}

const EXPIRED: &str = "This invite has expired. Ask for a new one.";

/// Why an invite no longer works, in words for whoever opened it.
fn invite_problem(
    uses: i64,
    max_uses: Option<i64>,
    expires_at: Option<i64>,
    revoked: i64,
) -> Option<&'static str> {
    if revoked != 0 {
        Some("This invite was turned off. Ask for a new one.")
    } else if max_uses.is_some_and(|m| uses >= m) {
        Some("This invite has been used as many times as it allows. Ask for a new one.")
    } else if expires_at.is_some_and(|e| e <= now()) {
        Some(EXPIRED)
    } else {
        None
    }
}

/// A member's name: trimmed, one line, at most [`limits::MEMBER_NAME`].
fn clean_member_name(name: &str) -> Outcome<String> {
    let name: String = name.split_whitespace().collect::<Vec<_>>().join(" ");
    if name.chars().count() > limits::MEMBER_NAME || name.chars().any(char::is_control) {
        return refuse(
            Code::Invalid,
            "Names can be up to 64 characters, on one line.",
        );
    }
    Ok(name)
}

type ChannelRow = (
    String,
    String,
    String,
    String,
    String,
    Option<String>,
    i64,
    i64,
    String,
    Option<i64>,
    Option<i64>,
    Option<i64>,
);
const CHANNEL_COLUMNS: &str =
    "id, community, name, kind, topic, category, position, follows_category, overrides, voice_limit, slow_mode_seconds, voice_kbps";

fn channel_from(row: &ChannelRow) -> Channel {
    Channel {
        id: row.0.clone(),
        community: row.1.clone(),
        name: row.2.clone(),
        kind: kind_from(&row.3),
        topic: row.4.clone(),
        category: row.5.clone(),
        follows_category: row.7 != 0,
        overrides: access::overrides_from(&row.8),
        slow_mode_seconds: row.10.map(|n| n as u32),
        voice_kbps: row.11.map(|n| n as u32),
        voice_limit: row.9.filter(|n| *n > 0).map(|n| n as u32),
    }
}

/// A category's id, name, position and overrides.
type CategoryRow = (String, String, i64, String);

fn category_from(community: &str, (id, name, _, overrides): &CategoryRow) -> Category {
    Category {
        id: id.clone(),
        community: community.into(),
        name: name.clone(),
        overrides: access::overrides_from(overrides),
    }
}

/// Include the answer around the list. Count one comma per message.
fn page_budget() -> Outcome<usize> {
    let empty = selfchat_proto::community::CommunityResponse::Messages {
        messages: Vec::new(),
        more: false,
    };
    Ok(limits::PAGE_BYTES - serde_json::to_vec(&empty)?.len())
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
    String,
    Option<String>,
    Option<i64>,
    Option<String>,
);
const MESSAGE_COLUMNS: &str =
    "id, channel, author, text, nonce, reply_to, sent_at, edited_at, mentions, pinned_by, pinned_at, embed";

type FileRow = (String, String, String, i64, Option<i64>, Option<i64>);
/// A file's row, then its community, message and uploader.
type OwnedFileRow = (
    String,
    String,
    String,
    i64,
    Option<i64>,
    Option<i64>,
    String,
    Option<String>,
    String,
);
const FILE_COLUMNS: &str = "id, name, mime, size, width, height";

fn file_from(row: &FileRow) -> CommunityFile {
    CommunityFile {
        id: row.0.clone(),
        name: row.1.clone(),
        mime: row.2.clone(),
        size: row.3.max(0) as u64,
        width: row.4.map(|w| w as u32),
        height: row.5.map(|h| h as u32),
    }
}

/// How long an uploaded file waits for a message to carry it.
pub const STRAY_FILE_MS: i64 = 24 * 60 * 60 * 1000;

/// A file's name: no folders, no control characters, not too long.
fn clean_file_name(name: &str) -> Outcome<String> {
    let name: String = name
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or_default()
        .chars()
        .filter(|c| !c.is_control())
        .collect();
    let name = name.trim();
    if name.is_empty() {
        return refuse(Code::Invalid, "The file needs a name.");
    }
    if name.chars().count() > limits::FILE_NAME {
        return refuse(Code::Invalid, "That file's name is too long.");
    }
    Ok(name.to_string())
}

/// A file's type: `type/subtype`, or a plain download when it isn't one.
fn clean_mime(mime: &str) -> String {
    let mime = mime.trim().to_ascii_lowercase();
    let ok = mime.len() <= 100
        && mime.split_once('/').is_some_and(|(a, b)| {
            !a.is_empty()
                && !b.is_empty()
                && mime
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || "/.+-_".contains(c))
        });
    if ok {
        mime
    } else {
        "application/octet-stream".into()
    }
}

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

    /// What someone may do in a community as a whole; refuses if they
    /// aren't in it.
    pub async fn community_permissions(
        &self,
        community: &str,
        identity: &str,
    ) -> Outcome<std::collections::BTreeSet<Permission>> {
        let mut conn = self.pool().acquire().await?;
        Ok(access::access_in(&mut conn, community, identity)
            .await?
            .community())
    }

    /// Whether someone in a community may do this there.
    pub async fn may(
        &self,
        community: &str,
        identity: &str,
        permission: Permission,
    ) -> Outcome<bool> {
        Ok(self
            .community_permissions(community, identity)
            .await?
            .contains(&permission))
    }

    /// The channels someone can see in a community (none if they aren't in it).
    pub async fn visible_channels(
        &self,
        community: &str,
        identity: &str,
    ) -> Outcome<std::collections::HashSet<String>> {
        let mut conn = self.pool().acquire().await?;
        access::visible_channels_in(&mut conn, community, identity).await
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
        let mut tx = self.change().await?;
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
        // The roles every community starts with.
        let starting = [
            (
                selfchat_proto::community::EVERYONE,
                "everyone",
                None,
                0,
                false,
                Permission::EVERYONE_DEFAULT,
            ),
            (
                "moderators",
                "Moderators",
                Some("aqua"),
                1,
                true,
                Permission::MODERATOR_DEFAULT,
            ),
        ];
        for (id, name, color, position, listed, permissions) in starting {
            sqlx::query("INSERT INTO roles (community, id, name, color, position, listed, permissions) VALUES ($1, $2, $3, $4, $5, $6, $7)")
                .bind(key)
                .bind(id)
                .bind(name)
                .bind(color)
                .bind(position as i64)
                .bind(listed as i64)
                .bind(serde_json::to_string(permissions)?)
                .execute(&mut *conn)
                .await?;
        }
        tx.commit().await?;
        self.summary(key).await
    }

    pub async fn summary(&self, community: &str) -> Outcome<CommunitySummary> {
        let mut conn = self.pool().acquire().await?;
        summary_in(&mut conn, community).await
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
        shows: Shows<'_>,
    ) -> Outcome<CommunityState> {
        // The newest event number first: a change made while the rest is
        // read is then replayed to the app by catching up (it's the whole
        // thing each time), never missed.
        let latest = self.latest_event().await?;
        let mut conn = self.pool().acquire().await?;
        let conn = &mut *conn;
        let me = access::access_in(conn, community, identity).await?;
        let manage = me.community().contains(&Permission::ManageChannels);
        let visible = access::visible_channels_in(conn, community, identity).await?;
        let summary = summary_in(conn, community).await?;
        let rows: Vec<ChannelRow> = sqlx::query_as(sql(format!(
            "SELECT {CHANNEL_COLUMNS} FROM channels WHERE community = $1 ORDER BY position, id"
        )))
        .bind(community)
        .fetch_all(&mut *conn)
        .await?;
        // Only the channels you can see; categories with none of them only
        // for people who look after channels.
        let rows: Vec<ChannelRow> = rows
            .into_iter()
            .filter(|r| visible.contains(&r.0))
            .collect();
        let channels = rows.iter().map(channel_from).collect();
        let categories: Vec<CategoryRow> = sqlx::query_as(
            "SELECT id, name, position, overrides FROM categories WHERE community = $1 ORDER BY position, id",
        )
        .bind(community)
        .fetch_all(&mut *conn)
        .await?;
        let categories: Vec<CategoryRow> = categories
            .into_iter()
            .filter(|k| manage || rows.iter().any(|c| c.5.as_deref() == Some(k.0.as_str())))
            .collect();
        let layout = layout_from(&rows, &categories);
        let categories = categories
            .iter()
            .map(|k| category_from(community, k))
            .collect();
        let member_rows: Vec<MemberRow> = sqlx::query_as(
            "SELECT m.identity, m.role, m.joined_at, p.name, p.name_color FROM members m              LEFT JOIN profiles p ON p.identity = m.identity WHERE m.community = $1 ORDER BY m.joined_at, m.identity",
        )
        .bind(community)
        .fetch_all(&mut *conn)
        .await?;
        let mut members = Vec::with_capacity(member_rows.len());
        for row in member_rows {
            let shown = shows(&row.0);
            members.push(member_from(conn, community, row, shown, &me.all).await?);
        }
        Ok(CommunityState {
            summary,
            channels,
            categories,
            layout,
            members,
            role: me.tier(),
            roles: me.all.clone(),
            owner: access::owner_in(conn, community).await?.unwrap_or_default(),
            latest,
            // Who's in voice and playing is filled in by whoever knows (`serve`).
            voice: Vec::new(),
            playing: Vec::new(),
            emoji: emoji::emoji_in(conn, community).await?,
        })
    }

    /// Changes a community's name or description.
    pub async fn update_community(
        &self,
        community: &str,
        by: &str,
        name: Option<&str>,
        description: Option<&str>,
    ) -> Outcome<LiveEvent> {
        let name = name.map(|n| clean_name(n, "community")).transpose()?;
        let description = description.map(clean_topic).transpose()?;
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, community).await?;
        require(
            conn,
            community,
            by,
            At::Community,
            Permission::ManageCommunity,
            "You can't change this community.",
        )
        .await?;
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
        if let Some(problem) = invite_problem(uses, max_uses, expires_at, revoked) {
            return refuse(Code::Expired, problem);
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
        if max_uses == Some(0) || expires_at.is_some_and(|e| e <= now()) {
            return refuse(Code::Invalid, "That invite would never work.");
        }
        let code = new_invite_code();
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, community).await?;
        require(
            conn,
            community,
            by,
            At::Community,
            Permission::Invite,
            "You can't invite people here.",
        )
        .await?;
        sqlx::query("INSERT INTO invites (code, community, made_by, uses, max_uses, expires_at, revoked, created_at) VALUES ($1, $2, $3, 0, $4, $5, 0, $6)")
            .bind(&code)
            .bind(community)
            .bind(by)
            .bind(max_uses.map(i64::from))
            .bind(expires_at)
            .bind(now())
            .execute(&mut *conn)
            .await?;
        tx.commit().await?;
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
        // People who can remove members look after everyone's invites.
        let manage = self.may(community, by, Permission::RemoveMembers).await?;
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
            if !manage && made_by != by {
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
        let manage = self.may(community, by, Permission::RemoveMembers).await?;
        let made_by: Option<(String,)> =
            sqlx::query_as("SELECT made_by FROM invites WHERE code = $1 AND community = $2")
                .bind(code)
                .bind(community)
                .fetch_optional(self.pool())
                .await?;
        let Some((made_by,)) = made_by else {
            return refuse(Code::NotFound, "This invite doesn't exist.");
        };
        if made_by != by && !manage {
            return refuse(
                Code::NotAllowed,
                "Only whoever made an invite, and people who can remove members, can turn it off.",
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
    pub async fn join(
        &self,
        code: &str,
        identity: &str,
        shown: ShownStatus,
    ) -> Outcome<(String, Option<LiveEvent>)> {
        let code = code.trim();
        let invited: Option<(String,)> =
            sqlx::query_as("SELECT community FROM invites WHERE code = $1")
                .bind(code)
                .fetch_optional(self.pool())
                .await?;
        let Some((community,)) = invited else {
            return refuse(Code::NotFound, "This invite doesn't exist.");
        };
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        // Everything below is decided under the community's lock, so a ban,
        // a removal or another join can't come in between the checks and the
        // new member.
        lock_community(conn, &community).await?;
        // Already in it: opening the link again just opens the community,
        // even once the invite is used up.
        if role_in(conn, &community, identity).await?.is_some() {
            return Ok((community, None));
        }
        let banned: Option<(i64,)> =
            sqlx::query_as("SELECT banned_at FROM bans WHERE community = $1 AND identity = $2")
                .bind(&community)
                .bind(identity)
                .fetch_optional(&mut *conn)
                .await?;
        if banned.is_some() {
            return refuse(Code::Banned, "You can't join this community.");
        }
        // Counts the use only while the invite still has one left.
        let used = sqlx::query(
            "UPDATE invites SET uses = uses + 1 WHERE code = $1 AND revoked = 0 AND (max_uses IS NULL OR uses < max_uses)              AND (expires_at IS NULL OR expires_at > $2)",
        )
        .bind(code)
        .bind(now())
        .execute(&mut *conn)
        .await?;
        if used.rows_affected() != 1 {
            let state: Option<InviteState> = sqlx::query_as(
                "SELECT community, uses, max_uses, expires_at, revoked FROM invites WHERE code = $1",
            )
            .bind(code)
            .fetch_optional(&mut *conn)
            .await?;
            let problem = state
                .and_then(|(_, uses, max_uses, expires_at, revoked)| {
                    invite_problem(uses, max_uses, expires_at, revoked)
                })
                .unwrap_or(EXPIRED);
            return refuse(Code::Expired, problem);
        }
        let joined_at = now();
        sqlx::query("INSERT INTO members (community, identity, role, joined_at) VALUES ($1, $2, 'member', $3)")
            .bind(&community)
            .bind(identity)
            .bind(joined_at)
            .execute(&mut *conn)
            .await?;
        let _ = joined_at;
        let Some(member) = one_member_in(conn, &community, identity, shown).await? else {
            return Err(Fail::Refused(
                Code::Server,
                "Joining didn't finish. Try again.".into(),
            ));
        };
        let event = record(conn, &community, EventKind::MemberJoined { member }).await?;
        tx.commit().await?;
        Ok((community, Some(event)))
    }

    /// Leaves a community. The owner can't.
    pub async fn leave(&self, community: &str, identity: &str) -> Outcome<LiveEvent> {
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, community).await?;
        if member_in(conn, community, identity).await? == Role::Owner {
            return refuse(Code::NotAllowed, "The owner can't leave their community.");
        }
        let event = drop_member(conn, community, identity).await?;
        tx.commit().await?;
        Ok(event)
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
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, community).await?;
        let me = access::access_in(conn, community, by).await?;
        let mine = me.community();
        if ban {
            need(&mine, Permission::BanMembers, "You can't ban people here.")?;
        } else {
            need(
                &mine,
                Permission::RemoveMembers,
                "You can't remove people here.",
            )?;
        }
        if identity == by {
            return refuse(Code::Invalid, "You can't remove yourself. Leave instead.");
        }
        let their_role = role_in(conn, community, identity).await?;
        if their_role.is_some() {
            // Only people below you: never the owner, never your equals.
            let them = access::access_in(conn, community, identity).await?;
            if them.owner || them.rank() >= me.rank() {
                return refuse(
                    Code::NotAllowed,
                    "You can only remove people whose roles are below yours.",
                );
            }
        }
        if ban {
            let banned = sqlx::query("INSERT INTO bans (community, identity, banned_at, banned_by) VALUES ($1, $2, $3, $4) ON CONFLICT (community, identity) DO NOTHING")
                .bind(community)
                .bind(identity)
                .bind(now())
                .bind(by)
                .execute(&mut *conn)
                .await?;
            if banned.rows_affected() == 1 {
                let action = ModeratorAction::MemberBanned {
                    identity: identity.into(),
                    name: String::new(),
                };
                moderation::log(conn, community, by, action).await?;
            }
        } else if their_role.is_some() {
            let action = ModeratorAction::MemberRemoved {
                identity: identity.into(),
                name: String::new(),
            };
            moderation::log(conn, community, by, action).await?;
        }
        let event = if their_role.is_none() {
            None
        } else {
            Some(drop_member(conn, community, identity).await?)
        };
        tx.commit().await?;
        Ok(event)
    }

    pub async fn unban(&self, community: &str, by: &str, identity: &str) -> Outcome<()> {
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, community).await?;
        require(
            conn,
            community,
            by,
            At::Community,
            Permission::BanMembers,
            "You can't lift bans here.",
        )
        .await?;
        let lifted = sqlx::query("DELETE FROM bans WHERE community = $1 AND identity = $2")
            .bind(community)
            .bind(identity)
            .execute(&mut *conn)
            .await?;
        if lifted.rows_affected() == 1 {
            let action = ModeratorAction::MemberUnbanned {
                identity: identity.into(),
                name: String::new(),
            };
            moderation::log(conn, community, by, action).await?;
        }
        tx.commit().await?;
        Ok(())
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

    /// The channel's community and what someone may do there, if they can
    /// see it. A channel they can't see is "no such channel".
    pub async fn channel_for(
        &self,
        channel: &str,
        identity: &str,
    ) -> Outcome<(String, std::collections::BTreeSet<Permission>)> {
        let community = self.channel_community(channel).await?;
        let mut conn = self.pool().acquire().await?;
        let me = match access::access_in(&mut conn, &community, identity).await {
            Ok(me) => me,
            Err(Fail::Refused(..)) => return refuse(Code::NotFound, "There's no such channel."),
            Err(e) => return Err(e),
        };
        let set = me.at(&mut conn, &community, At::Channel(channel)).await?;
        Ok((community, set))
    }

    /// A voice channel, for someone who may join it: its community, its
    /// limit, and whether they may join it when it's full (they may move
    /// others).
    pub async fn voice_channel_for(&self, channel: &str, identity: &str) -> Outcome<VoiceSeat> {
        let (community, set) = self.channel_for(channel, identity).await?;
        need(
            &set,
            Permission::JoinVoice,
            "You can't join this voice channel.",
        )?;
        let row: Option<(String, Option<i64>)> =
            sqlx::query_as("SELECT kind, voice_limit FROM channels WHERE id = $1")
                .bind(channel)
                .fetch_optional(self.pool())
                .await?;
        match row {
            Some((kind, limit)) if kind_from(&kind) == ChannelKind::Voice => Ok(VoiceSeat {
                community,
                limit: limit.filter(|n| *n > 0).map(|n| n as usize),
                when_full: set.contains(&Permission::MoveOthers),
            }),
            Some(_) => refuse(Code::Invalid, "That's a text channel, not a voice channel."),
            None => refuse(Code::NotFound, "There's no such channel."),
        }
    }

    /// The community of a channel where `identity` may do `permission`.
    pub async fn may_in_channel(
        &self,
        channel: &str,
        identity: &str,
        permission: Permission,
        message: &str,
    ) -> Outcome<String> {
        let (community, set) = self.channel_for(channel, identity).await?;
        need(&set, permission, message)?;
        Ok(community)
    }

    pub async fn create_channel(
        &self,
        community: &str,
        by: &str,
        name: &str,
        kind: ChannelKind,
        category: Option<&str>,
    ) -> Outcome<(Channel, Vec<LiveEvent>)> {
        self.create_channel_with_roles(community, by, name, kind, category, None)
            .await
    }

    pub async fn create_channel_with_roles(
        &self,
        community: &str,
        by: &str,
        name: &str,
        kind: ChannelKind,
        category: Option<&str>,
        private_roles: Option<&[String]>,
    ) -> Outcome<(Channel, Vec<LiveEvent>)> {
        let name = clean_name(name, "channel")?;
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, community).await?;
        let (me, here) = require(
            conn,
            community,
            by,
            category.map_or(At::Community, At::Category),
            Permission::ManageChannels,
            "You can't add channels here.",
        )
        .await?;
        if let Some(category) = category {
            let found: Option<(String,)> =
                sqlx::query_as("SELECT id FROM categories WHERE id = $1 AND community = $2")
                    .bind(category)
                    .bind(community)
                    .fetch_optional(&mut *conn)
                    .await?;
            if found.is_none() {
                return refuse(Code::NotFound, "There's no such category.");
            }
        }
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
        let mut overrides = Vec::new();
        if let Some(ids) = private_roles {
            use selfchat_proto::community::{OverrideTarget, PermissionOverride, EVERYONE};
            roles::only_mine(&[Permission::ViewChannel], &here)?;
            if ids.is_empty() || ids.len() > me.all.len() {
                return refuse(Code::Invalid, "Choose roles for this private channel.");
            }
            overrides.push(PermissionOverride {
                who: OverrideTarget::Role {
                    id: EVERYONE.into(),
                },
                allow: vec![],
                deny: vec![Permission::ViewChannel],
            });
            for (index, id) in ids.iter().enumerate() {
                if id == EVERYONE || ids[..index].contains(id) {
                    return refuse(
                        Code::Invalid,
                        "Choose each role once and leave out everyone.",
                    );
                }
                roles::below(&me, roles::role_of(&me, id)?)?;
                overrides.push(PermissionOverride {
                    who: OverrideTarget::Role { id: id.clone() },
                    allow: vec![Permission::ViewChannel],
                    deny: vec![],
                });
            }
        }
        let channel = Channel {
            id: new_id(),
            community: community.into(),
            name,
            kind,
            topic: String::new(),
            category: category.map(String::from),
            follows_category: private_roles.is_none(),
            overrides,
            slow_mode_seconds: None,
            voice_kbps: None,
            voice_limit: None,
        };
        sqlx::query("INSERT INTO channels (id, community, name, kind, topic, category, position, follows_category, overrides) VALUES ($1, $2, $3, $4, '', $5, $6, $7, $8)")
            .bind(&channel.id)
            .bind(community)
            .bind(&channel.name)
            .bind(kind_text(kind))
            .bind(category)
            .bind(next.unwrap_or(0))
            .bind(i64::from(channel.follows_category))
            .bind(serde_json::to_string(&channel.overrides)?)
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
        voice_limit: Option<u32>,
    ) -> Outcome<(Channel, LiveEvent)> {
        let community = self.channel_community(channel).await?;
        let name = name.map(|n| clean_name(n, "channel")).transpose()?;
        let topic = topic.map(clean_topic).transpose()?;
        if voice_limit.is_some_and(|n| n > selfchat_proto::community::limits::VOICE_LIMIT) {
            return refuse(
                Code::Invalid,
                &format!(
                    "A voice channel's limit can be up to {} people.",
                    selfchat_proto::community::limits::VOICE_LIMIT
                ),
            );
        }
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, &community).await?;
        channel_manager_in(conn, &community, channel, by, "change").await?;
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
        if let Some(limit) = voice_limit {
            sqlx::query("UPDATE channels SET voice_limit = $1 WHERE id = $2")
                .bind((limit > 0).then_some(limit as i64))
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

    pub async fn set_channel_limit(
        &self,
        channel: &str,
        by: &str,
        kind: ChannelKind,
        value: u32,
    ) -> Outcome<(Channel, LiveEvent)> {
        let community = self.channel_community(channel).await?;
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, &community).await?;
        channel_manager_in(conn, &community, channel, by, "change").await?;
        if roles::channel_in(conn, channel).await?.kind != kind {
            return refuse(
                Code::Invalid,
                "That setting belongs to a different kind of channel.",
            );
        }
        let query = match kind {
            ChannelKind::Voice if value == 0 || (6..=510).contains(&value) => {
                "UPDATE channels SET voice_kbps = $1 WHERE id = $2"
            }
            ChannelKind::Text if value <= 21600 => {
                "UPDATE channels SET slow_mode_seconds = $1 WHERE id = $2"
            }
            _ => return refuse(Code::Invalid, "Choose a supported channel setting."),
        };
        sqlx::query(query)
            .bind((value > 0).then_some(i64::from(value)))
            .bind(channel)
            .execute(&mut *conn)
            .await?;
        let updated = roles::channel_in(conn, channel).await?;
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
        let community = self.channel_community(channel).await?;
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, &community).await?;
        channel_manager_in(conn, &community, channel, by, "delete").await?;
        let deleted = delete_channel_in(conn, &community, channel).await?;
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
        let name = clean_name(name, "category")?;
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, community).await?;
        require(
            conn,
            community,
            by,
            At::Community,
            Permission::ManageChannels,
            "You can't add categories here.",
        )
        .await?;
        let (next,): (Option<i64>,) =
            sqlx::query_as("SELECT MAX(position) + 1 FROM categories WHERE community = $1")
                .bind(community)
                .fetch_one(&mut *conn)
                .await?;
        let category = Category {
            id: new_id(),
            community: community.into(),
            name,
            overrides: vec![],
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

    async fn category_community(&self, category: &str) -> Outcome<String> {
        let row: Option<(String,)> =
            sqlx::query_as("SELECT community FROM categories WHERE id = $1")
                .bind(category)
                .fetch_optional(self.pool())
                .await?;
        let Some((community,)) = row else {
            return refuse(Code::NotFound, "There's no such category.");
        };
        Ok(community)
    }

    pub async fn update_category(
        &self,
        category: &str,
        by: &str,
        name: &str,
    ) -> Outcome<(Category, LiveEvent)> {
        let community = self.category_community(category).await?;
        let name = clean_name(name, "category")?;
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, &community).await?;
        require(
            conn,
            &community,
            by,
            At::Category(category),
            Permission::ManageChannels,
            "You can't change this category.",
        )
        .await?;
        let done = sqlx::query("UPDATE categories SET name = $1 WHERE id = $2")
            .bind(&name)
            .bind(category)
            .execute(&mut *conn)
            .await?;
        if done.rows_affected() != 1 {
            return refuse(Code::NotFound, "There's no such category.");
        }
        let (overrides,): (String,) =
            sqlx::query_as("SELECT overrides FROM categories WHERE id = $1")
                .bind(category)
                .fetch_one(&mut *conn)
                .await?;
        let updated = Category {
            id: category.into(),
            community: community.clone(),
            name,
            overrides: access::overrides_from(&overrides),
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
        self.delete_category_with_channels(category, by, None).await
    }

    pub async fn delete_category_with_channels(
        &self,
        category: &str,
        by: &str,
        expected: Option<&[String]>,
    ) -> Outcome<Vec<LiveEvent>> {
        let community = self.category_community(category).await?;
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, &community).await?;
        require(
            conn,
            &community,
            by,
            At::Category(category),
            Permission::ManageChannels,
            "You can't delete this category.",
        )
        .await?;
        let exists: Option<(String,)> = sqlx::query_as("SELECT id FROM categories WHERE id = $1")
            .bind(category)
            .fetch_optional(&mut *conn)
            .await?;
        if exists.is_none() {
            return refuse(Code::NotFound, "There's no such category.");
        }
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
        let mut events = Vec::new();
        if let Some(ids) = expected {
            if ids.len() != moving.len() || moving.iter().any(|(id,)| !ids.contains(id)) {
                return refuse(
                    Code::Invalid,
                    "The channels changed. Review them before deleting the category.",
                );
            }
            for (id,) in &moving {
                channel_manager_in(conn, &community, id, by, "delete").await?;
            }
            for (id,) in &moving {
                events.push(delete_channel_in(conn, &community, id).await?);
            }
        } else {
            for (i, (id,)) in moving.iter().enumerate() {
                sqlx::query("UPDATE channels SET category = NULL, position = $1 WHERE id = $2")
                    .bind(next.unwrap_or(0) + i as i64)
                    .bind(id)
                    .execute(&mut *conn)
                    .await?;
            }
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
        events.extend([deleted, moved]);
        Ok(events)
    }

    /// Puts every channel and category in the order `layout` gives, in one
    /// step. It must hold each exactly once.
    pub async fn set_layout(
        &self,
        community: &str,
        by: &str,
        layout: &Layout,
    ) -> Outcome<LiveEvent> {
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, community).await?;
        require(
            conn,
            community,
            by,
            At::Community,
            Permission::ManageChannels,
            "You can't move channels here.",
        )
        .await?;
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
        self.message_page(&rows, limit as usize).await
    }

    /// History and search share a cursor: the last message actually sent.
    async fn message_page(
        &self,
        rows: &[MessageRow],
        limit: usize,
    ) -> Outcome<(Vec<Message>, bool)> {
        let mut page = Vec::new();
        let mut left = page_budget()?;
        for row in rows.iter().take(limit) {
            let mut message = self.with_extras(row).await?;
            let mut size = serde_json::to_vec(&message)?.len() + 1;
            if size > left {
                if !page.is_empty() {
                    break;
                }
                // Reactions are unbounded. Even an exceptionally popular
                // message must fit by itself so the cursor can advance.
                message.reactions.clear();
                size = serde_json::to_vec(&message)?.len() + 1;
            }
            left -= size;
            page.push(message);
        }
        let more = page.len() < rows.len();
        Ok((page, more))
    }

    /// A message with its reactions and files.
    async fn with_extras(&self, row: &MessageRow) -> Outcome<Message> {
        let reactions: Vec<(String, String)> = sqlx::query_as(
            "SELECT emoji, identity FROM reactions WHERE message = $1 ORDER BY at, identity",
        )
        .bind(&row.0)
        .fetch_all(self.pool())
        .await?;
        let files: Vec<FileRow> = sqlx::query_as(sql(format!(
            "SELECT {FILE_COLUMNS} FROM files WHERE message = $1 ORDER BY position"
        )))
        .bind(&row.0)
        .fetch_all(self.pool())
        .await?;
        Ok(message_from(
            row,
            group_reactions(reactions),
            files.iter().map(file_from).collect(),
        ))
    }

    /// A channel's pinned messages, newest pin first.
    pub async fn pins(&self, channel: &str, by: &str) -> Outcome<Vec<Message>> {
        self.channel_for(channel, by).await?;
        let rows: Vec<MessageRow> = sqlx::query_as(sql(format!(
            "SELECT {MESSAGE_COLUMNS} FROM messages WHERE channel = $1 AND pinned_at IS NOT NULL \
             ORDER BY pinned_at DESC, id DESC LIMIT $2"
        )))
        .bind(channel)
        .bind(limits::PAGE as i64)
        .fetch_all(self.pool())
        .await?;
        // Reserve room for the words of every pin first, then put back
        // as many pictures as fit, starting with the newest pin.
        let mut left = page_budget()?;
        let mut pins = Vec::new();
        let mut previews = Vec::new();
        for row in &rows {
            let mut pin = self.with_extras(row).await?;
            if pin.embed.as_ref().is_some_and(Embed::shows_media) {
                let full = pin.embed.take().unwrap();
                let words = full.clone().without_media();
                let extra = serde_json::to_vec(&full)?.len() - serde_json::to_vec(&words)?.len();
                previews.push((pins.len(), full, extra));
                pin.embed = Some(words);
            }
            let mut size = serde_json::to_vec(&pin)?.len() + 1;
            if size > left {
                pin.reactions.clear();
                size = serde_json::to_vec(&pin)?.len() + 1;
                if size > left {
                    break; // Even the text alone can exceed a frame.
                }
            }
            left -= size;
            pins.push(pin);
        }
        for (index, preview, extra) in previews {
            if index < pins.len() && extra <= left {
                pins[index].embed = Some(preview);
                left -= extra;
            }
        }
        Ok(pins)
    }

    /// Pins or unpins a message, as owner or moderator. Doing what's
    /// already done changes nothing and sends no event.
    pub async fn pin(&self, id: &str, by: &str, on: bool) -> Outcome<Option<LiveEvent>> {
        let message = self.message(id).await?;
        let community = self.channel_community(&message.channel).await?;
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, &community).await?;
        require(
            conn,
            &community,
            by,
            At::Channel(&message.channel),
            Permission::ManageMessages,
            "You can't pin messages in this channel.",
        )
        .await?;
        let changed = if on {
            sqlx::query("UPDATE messages SET pinned_by = $1, pinned_at = $2 WHERE id = $3 AND pinned_at IS NULL")
                .bind(by)
                .bind(now_ms())
                .bind(id)
                .execute(&mut *conn)
                .await?
        } else {
            sqlx::query("UPDATE messages SET pinned_by = NULL, pinned_at = NULL WHERE id = $1 AND pinned_at IS NOT NULL")
                .bind(id)
                .execute(&mut *conn)
                .await?
        };
        if changed.rows_affected() == 0 {
            return Ok(None);
        }
        let row: MessageRow = sqlx::query_as(sql(format!(
            "SELECT {MESSAGE_COLUMNS} FROM messages WHERE id = $1"
        )))
        .bind(id)
        .fetch_one(&mut *conn)
        .await?;
        let message = message_from(
            &row,
            reactions_in(conn, id).await?,
            files_in(conn, id).await?,
        );
        let event = record(conn, &community, EventKind::MessagePinned { message }).await?;
        tx.commit().await?;
        Ok(Some(event))
    }

    // Files -------------------------------------------------------------------

    /// Checks an upload before its bytes arrive: you're in the channel's
    /// community, and the file isn't too big. Returns its clean name and type.
    pub async fn check_upload(
        &self,
        channel: &str,
        by: &str,
        name: &str,
        mime: &str,
        size: u64,
    ) -> Outcome<(String, String, String)> {
        let (community, set) = self.channel_for(channel, by).await?;
        need(
            &set,
            Permission::AttachFiles,
            "You can't send files in this channel.",
        )?;
        if size > limits::FILE {
            return refuse(
                Code::Invalid,
                "That file is too big: files can be up to 100 MB.",
            );
        }
        Ok((community, clean_file_name(name)?, clean_mime(mime)))
    }

    /// Keeps a file that has arrived, waiting for a message to carry it.
    #[allow(clippy::too_many_arguments)]
    pub async fn add_file(
        &self,
        id: &str,
        community: &str,
        channel: &str,
        by: &str,
        name: &str,
        mime: &str,
        size: u64,
        width: Option<u32>,
        height: Option<u32>,
    ) -> Outcome<CommunityFile> {
        sqlx::query(
            "INSERT INTO files (id, community, channel, uploader, message, position, name, mime, size, width, height, created_at) \
             VALUES ($1, $2, $3, $4, NULL, 0, $5, $6, $7, $8, $9, $10)",
        )
        .bind(id)
        .bind(community)
        .bind(channel)
        .bind(by)
        .bind(name)
        .bind(mime)
        .bind(size as i64)
        .bind(width.map(i64::from))
        .bind(height.map(i64::from))
        .bind(now_ms())
        .execute(self.pool())
        .await?;
        Ok(CommunityFile {
            id: id.into(),
            name: name.into(),
            mime: mime.into(),
            size,
            width,
            height,
        })
    }

    /// A file in a message, for someone in its community.
    pub async fn file_for(&self, id: &str, by: &str) -> Outcome<CommunityFile> {
        // An emoji's picture belongs to the whole community, not a channel.
        if let Some(file) = self.emoji_file_for(id, by).await? {
            return Ok(file);
        }
        if let Some(file) = self.picture_file_for(id, by).await? {
            return Ok(file);
        }
        let row: Option<OwnedFileRow> = sqlx::query_as(sql(format!(
            "SELECT {FILE_COLUMNS}, community, message, uploader FROM files WHERE id = $1"
        )))
        .bind(id)
        .fetch_optional(self.pool())
        .await?;
        let Some((fid, name, mime, size, width, height, community, message, uploader)) = row else {
            return refuse(Code::NotFound, "There's no such file.");
        };
        // Until it's in a message, only whoever uploaded it; then whoever
        // can see the message's channel.
        let allowed = match message {
            Some(_) => {
                let channel: Option<(String,)> =
                    sqlx::query_as("SELECT channel FROM files WHERE id = $1")
                        .bind(&fid)
                        .fetch_optional(self.pool())
                        .await?;
                match channel {
                    Some((channel,)) => self.channel_for(&channel, by).await.is_ok(),
                    None => false,
                }
            }
            None => uploader == by,
        };
        let _ = community;
        if !allowed {
            return refuse(Code::NotFound, "There's no such file.");
        }
        Ok(file_from(&(fid, name, mime, size, width, height)))
    }

    /// Files no message took within [`STRAY_FILE_MS`]: their rows go, and
    /// the ids come back so their bytes can go too.
    pub async fn drop_stray_files(&self) -> Outcome<Vec<String>> {
        let before = now_ms() - STRAY_FILE_MS;
        let ids: Vec<(String,)> =
            sqlx::query_as("SELECT id FROM files WHERE message IS NULL AND created_at < $1")
                .bind(before)
                .fetch_all(self.pool())
                .await?;
        sqlx::query("DELETE FROM files WHERE message IS NULL AND created_at < $1")
            .bind(before)
            .execute(self.pool())
            .await?;
        Ok(ids.into_iter().map(|(id,)| id).collect())
    }

    /// Whether a file is still kept (in a message, waiting for one, an
    /// emoji's picture, or a community's picture or banner).
    pub async fn file_exists(&self, id: &str) -> Outcome<bool> {
        let row: Option<(String,)> = sqlx::query_as("SELECT id FROM files WHERE id = $1")
            .bind(id)
            .fetch_optional(self.pool())
            .await?;
        Ok(row.is_some() || self.is_emoji_file(id).await? || self.is_picture_file(id).await?)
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
        self.with_extras(&row).await
    }

    /// Posts a message. The same `nonce` from the same person in the same
    /// channel returns the message already posted, without a second event.
    #[allow(clippy::too_many_arguments)]
    pub async fn send(
        &self,
        channel: &str,
        by: &str,
        text: &str,
        nonce: &str,
        reply_to: Option<&str>,
        files: &[String],
        mentions: &[String],
    ) -> Outcome<(Message, Option<LiveEvent>)> {
        let community = self.channel_community(channel).await?;
        // A message of only files needs no words.
        let text = if files.is_empty() || !text.trim().is_empty() {
            clean_message(text)?
        } else {
            String::new()
        };
        if files.len() > limits::FILES {
            return refuse(Code::Invalid, "That's too many files for one message.");
        }
        if nonce.is_empty() || nonce.len() > 64 {
            return refuse(Code::Invalid, "The message needs an id from the app.");
        }
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        // Under the community's lock: still a member, the channel still
        // there, the nonce not used by a twin request, and the message
        // numbered after the last one in its channel.
        lock_community(conn, &community).await?;
        let (_, allowed) = require(
            conn,
            &community,
            by,
            At::Channel(channel),
            Permission::SendMessages,
            "You can't send messages in this channel.",
        )
        .await?;
        if !files.is_empty() {
            need(
                &allowed,
                Permission::AttachFiles,
                "You can't send files in this channel.",
            )?;
        }
        let channel_here: Option<(String,)> =
            sqlx::query_as("SELECT id FROM channels WHERE id = $1")
                .bind(channel)
                .fetch_optional(&mut *conn)
                .await?;
        if channel_here.is_none() {
            return refuse(Code::NotFound, "There's no such channel.");
        }
        let already: Option<(String,)> = sqlx::query_as(
            "SELECT id FROM messages WHERE channel = $1 AND author = $2 AND nonce = $3",
        )
        .bind(channel)
        .bind(by)
        .bind(nonce)
        .fetch_optional(&mut *conn)
        .await?;
        if let Some((id,)) = already {
            tx.rollback().await?;
            return Ok((self.message(&id).await?, None));
        }
        // Retry of an accepted nonce was handled above. Serialize the rate
        // check with the insert so two simultaneous posts cannot slip through.
        if !allowed.contains(&Permission::ManageMessages) {
            let (seconds,): (Option<i64>,) =
                sqlx::query_as("SELECT slow_mode_seconds FROM channels WHERE id = $1")
                    .bind(channel)
                    .fetch_one(&mut *conn)
                    .await?;
            if let Some(seconds) = seconds {
                let (last,): (Option<i64>,) = sqlx::query_as(
                    "SELECT MAX(sent_at) FROM messages WHERE channel = $1 AND author = $2",
                )
                .bind(channel)
                .bind(by)
                .fetch_one(&mut *conn)
                .await?;
                if last.is_some_and(|at| now_ms() - at < seconds * 1000) {
                    return refuse(
                        Code::TooMany,
                        "Slow mode is on. Wait before sending another message.",
                    );
                }
            }
        }
        if let Some(reply_to) = reply_to {
            let found: Option<(String,)> =
                sqlx::query_as("SELECT id FROM messages WHERE id = $1 AND channel = $2")
                    .bind(reply_to)
                    .bind(channel)
                    .fetch_optional(&mut *conn)
                    .await?;
            if found.is_none() {
                return refuse(Code::NotFound, "The message you're replying to is gone.");
            }
        }
        // Your own uploads to this channel, not in another message yet.
        let mut carried = Vec::with_capacity(files.len());
        for id in files {
            let row: Option<FileRow> = sqlx::query_as(sql(format!(
                "SELECT {FILE_COLUMNS} FROM files WHERE id = $1 AND channel = $2 AND uploader = $3 AND message IS NULL"
            )))
            .bind(id)
            .bind(channel)
            .bind(by)
            .fetch_optional(&mut *conn)
            .await?;
            match row {
                Some(row) if !carried.iter().any(|f: &CommunityFile| &f.id == id) => {
                    carried.push(file_from(&row))
                }
                _ => {
                    return refuse(
                        Code::NotFound,
                        "A file in that message didn't upload. Try sending it again.",
                    )
                }
            }
        }
        // Only people in the community, each once.
        let mut mentioned: Vec<String> = Vec::new();
        for who in mentions.iter().take(limits::MENTIONS) {
            if !mentioned.contains(who) && role_in(conn, &community, who).await?.is_some() {
                mentioned.push(who.clone());
            }
        }
        // Strictly after the channel's newest message, so everyone sorts a
        // channel the way its events arrived, even within one millisecond.
        let (newest,): (Option<i64>,) =
            sqlx::query_as("SELECT MAX(sent_at) FROM messages WHERE channel = $1")
                .bind(channel)
                .fetch_one(&mut *conn)
                .await?;
        let message = Message {
            id: new_id(),
            channel: channel.into(),
            author: by.into(),
            text,
            nonce: nonce.into(),
            reply_to: reply_to.map(String::from),
            sent_at: now_ms().max(newest.map_or(0, |n| n + 1)),
            edited_at: None,
            reactions: vec![],
            files: carried,
            mentions: mentioned,
            pinned: None,
            embed: None,
        };
        sqlx::query(sql(format!(
            "INSERT INTO messages ({MESSAGE_COLUMNS}) VALUES ($1, $2, $3, $4, $5, $6, $7, NULL, $8, NULL, NULL, NULL)"
        )))
        .bind(&message.id)
        .bind(channel)
        .bind(by)
        .bind(&message.text)
        .bind(nonce)
        .bind(reply_to)
        .bind(message.sent_at)
        .bind(serde_json::to_string(&message.mentions)?)
        .execute(&mut *conn)
        .await?;
        for (i, file) in message.files.iter().enumerate() {
            sqlx::query("UPDATE files SET message = $1, position = $2 WHERE id = $3")
                .bind(&message.id)
                .bind(i as i64)
                .bind(&file.id)
                .execute(&mut *conn)
                .await?;
        }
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

    /// A preview may arrive after an edit or a change of permissions.
    /// Check both against the message under the community lock.
    pub async fn set_embed(&self, id: &str, by: &str, embed: Embed) -> Outcome<LiveEvent> {
        let absent = || Fail::Refused(Code::NotFound, "There's no such message.".into());
        let (community, channel): (String, String) = sqlx::query_as(
            "SELECT c.community, m.channel FROM messages m JOIN channels c ON m.channel = c.id WHERE m.id = $1",
        ).bind(id).fetch_optional(self.pool()).await?.ok_or_else(absent)?;
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, &community).await?;
        let (_, allowed) = require(
            conn,
            &community,
            by,
            At::Channel(&channel),
            Permission::SendMessages,
            "You can't send messages in this channel.",
        )
        .await
        .map_err(|e| match e {
            Fail::Refused(Code::NotFound, _) => absent(),
            other => other,
        })?;
        let (author, text): (String, String) =
            sqlx::query_as("SELECT author, text FROM messages WHERE id = $1")
                .bind(id)
                .fetch_optional(&mut *conn)
                .await?
                .ok_or_else(absent)?;
        if author != by {
            return refuse(Code::NotAllowed, "You can only change your own messages.");
        }
        let embed = embed.cleaned();
        if !embed.valid() || !text.contains(&embed.url) {
            return refuse(
                Code::Invalid,
                "That preview doesn't match a link in the message.",
            );
        }
        if embed.shows_media() {
            need(
                &allowed,
                Permission::AttachFiles,
                "You can't send files in this channel.",
            )?;
        }
        sqlx::query("UPDATE messages SET embed = $1 WHERE id = $2")
            .bind(serde_json::to_string(&embed)?)
            .bind(id)
            .execute(&mut *conn)
            .await?;
        let event = record(
            conn,
            &community,
            EventKind::MessagePreview {
                channel,
                message: id.into(),
                embed,
            },
        )
        .await?;
        tx.commit().await?;
        Ok(event)
    }

    /// Changes your own message.
    pub async fn edit(&self, id: &str, by: &str, text: &str) -> Outcome<(Message, LiveEvent)> {
        let message = self.message(id).await?;
        let community = self.channel_community(&message.channel).await?;
        let text = clean_message(text)?;
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, &community).await?;
        require(
            conn,
            &community,
            by,
            At::Channel(&message.channel),
            Permission::ViewChannel,
            "There's no such channel.",
        )
        .await?;
        let row: Option<MessageRow> = sqlx::query_as(sql(format!(
            "SELECT {MESSAGE_COLUMNS} FROM messages WHERE id = $1"
        )))
        .bind(id)
        .fetch_optional(&mut *conn)
        .await?;
        let Some(row) = row else {
            return refuse(Code::NotFound, "There's no such message.");
        };
        if row.2 != by {
            return refuse(Code::NotAllowed, "You can only change your own messages.");
        }
        let embed = row.11.as_deref().filter(|json| {
            serde_json::from_str::<Embed>(json).is_ok_and(|e| text.contains(&e.url))
        });
        sqlx::query("UPDATE messages SET text = $1, edited_at = $2, embed = $3 WHERE id = $4")
            .bind(&text)
            .bind(now_ms())
            .bind(embed)
            .bind(id)
            .execute(&mut *conn)
            .await?;
        let row: MessageRow = sqlx::query_as(sql(format!(
            "SELECT {MESSAGE_COLUMNS} FROM messages WHERE id = $1"
        )))
        .bind(id)
        .fetch_one(&mut *conn)
        .await?;
        let reactions = reactions_in(conn, id).await?;
        let files = files_in(conn, id).await?;
        let edited = message_from(&row, reactions, files);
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
        let community = self.channel_community(&message.channel).await?;
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, &community).await?;
        let me = access::access_in(conn, &community, by).await?;
        let here = me
            .at(conn, &community, At::Channel(&message.channel))
            .await?;
        let author: Option<(String,)> = sqlx::query_as("SELECT author FROM messages WHERE id = $1")
            .bind(id)
            .fetch_optional(&mut *conn)
            .await?;
        let Some((author,)) = author else {
            return refuse(Code::NotFound, "There's no such message.");
        };
        if author != by && !here.contains(&Permission::ManageMessages) {
            return refuse(Code::NotAllowed, "You can only delete your own messages.");
        }
        sqlx::query("DELETE FROM reactions WHERE message = $1")
            .bind(id)
            .execute(&mut *conn)
            .await?;
        sqlx::query("DELETE FROM messages WHERE id = $1")
            .bind(id)
            .execute(&mut *conn)
            .await?;
        if author != by {
            let action = ModeratorAction::MessageDeleted {
                identity: author,
                name: String::new(),
                channel: Some(message.channel.clone()),
            };
            moderation::log(conn, &community, by, action).await?;
        }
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
        let community = self.channel_community(&message.channel).await?;
        let emoji = emoji.trim();
        if emoji.is_empty() || emoji.chars().count() > limits::REACTION {
            return refuse(Code::Invalid, "That isn't a reaction.");
        }
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, &community).await?;
        require(
            conn,
            &community,
            by,
            At::Channel(&message.channel),
            Permission::AddReactions,
            "You can't react in this channel.",
        )
        .await?;
        let here: Option<(String,)> = sqlx::query_as("SELECT id FROM messages WHERE id = $1")
            .bind(id)
            .fetch_optional(&mut *conn)
            .await?;
        if here.is_none() {
            return refuse(Code::NotFound, "There's no such message.");
        }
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

    // Profiles ---------------------------------------------------------------

    /// Sets the name and name colour someone shows with in every community
    /// on this server, and tells each of them. Nothing changes, and no
    /// event is sent, when they're the same as before.
    pub async fn set_profile(
        &self,
        identity: &str,
        name: &str,
        name_color: Option<&str>,
        shown: ShownStatus,
    ) -> Outcome<Vec<LiveEvent>> {
        let name = clean_member_name(name)?;
        let name_color = name_color.map(str::trim).filter(|c| !c.is_empty());
        if name_color.is_some_and(|c| !selfchat_proto::dm::name_color(c)) {
            return refuse(Code::Invalid, "That isn't a name colour.");
        }
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        let mut communities: Vec<(String,)> =
            sqlx::query_as("SELECT community FROM members WHERE identity = $1")
                .bind(identity)
                .fetch_all(&mut *conn)
                .await?;
        // Locked in one order, so two of these at once can't wait on each other.
        communities.sort();
        for (community,) in &communities {
            lock_community(conn, community).await?;
        }
        if profile_in(conn, identity).await? == (name.clone(), name_color.map(String::from)) {
            return Ok(vec![]);
        }
        sqlx::query(
            "INSERT INTO profiles (identity, name, name_color, updated_at) VALUES ($1, $2, $3, $4) \
             ON CONFLICT (identity) DO UPDATE SET name = excluded.name, name_color = excluded.name_color, updated_at = excluded.updated_at",
        )
        .bind(identity)
        .bind(&name)
        .bind(name_color)
        .bind(now())
        .execute(&mut *conn)
        .await?;
        let mut events = Vec::with_capacity(communities.len());
        for (community,) in &communities {
            if let Some(member) = one_member_in(conn, community, identity, shown).await? {
                events.push(record(conn, community, EventKind::MemberUpdated { member }).await?);
            }
        }
        tx.commit().await?;
        Ok(events)
    }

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

/// Takes someone out of a community and records it, in the caller's
/// transaction. Refuses if they're already gone, so leaving twice at once
/// is one event.
async fn drop_member(
    conn: &mut AnyConnection,
    community: &str,
    identity: &str,
) -> Outcome<LiveEvent> {
    sqlx::query("DELETE FROM member_roles WHERE community = $1 AND identity = $2")
        .bind(community)
        .bind(identity)
        .execute(&mut *conn)
        .await?;
    let gone = sqlx::query("DELETE FROM members WHERE community = $1 AND identity = $2")
        .bind(community)
        .bind(identity)
        .execute(&mut *conn)
        .await?;
    if gone.rows_affected() != 1 {
        return refuse(
            Code::NotFound,
            "There's no such community, or you're not in it.",
        );
    }
    record(
        conn,
        community,
        EventKind::MemberLeft {
            identity: identity.into(),
        },
    )
    .await
}

fn message_from(row: &MessageRow, reactions: Vec<Reaction>, files: Vec<CommunityFile>) -> Message {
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
        files,
        mentions: serde_json::from_str(&row.8).unwrap_or_default(),
        embed: row.11.as_deref().and_then(|s| serde_json::from_str(s).ok()),
        pinned: match (&row.9, row.10) {
            (Some(by), Some(at)) => Some(Pinned { by: by.clone(), at }),
            _ => None,
        },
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

fn layout_from(channels: &[ChannelRow], categories: &[CategoryRow]) -> Layout {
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
            .map(|(id, _, _, _)| LayoutCategory {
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
    let categories: Vec<CategoryRow> = sqlx::query_as(
        "SELECT id, name, position, overrides FROM categories WHERE community = $1 ORDER BY position, id",
    )
    .bind(community)
    .fetch_all(&mut *conn)
    .await?;
    Ok(layout_from(&channels, &categories))
}

async fn summary_in(conn: &mut AnyConnection, community: &str) -> Outcome<CommunitySummary> {
    let row: Option<(String, String, String)> =
        sqlx::query_as("SELECT id, name, description FROM communities WHERE id = $1")
            .bind(community)
            .fetch_optional(&mut *conn)
            .await?;
    let Some((id, name, description)) = row else {
        return refuse(Code::NotFound, "There's no such community.");
    };
    let (members,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM members WHERE community = $1")
        .bind(community)
        .fetch_one(&mut *conn)
        .await?;
    let (picture, banner) = pictures::pictures_in(conn, community).await?;
    Ok(CommunitySummary {
        id,
        name,
        description,
        members: members as u32,
        picture,
        banner,
    })
}

/// Requests that arrive at the same moment, on purpose. Each test fires a
/// crowd of them at once and then checks what the database says.
#[cfg(test)]
mod races {
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::time::Duration;

    use selfchat_proto::identity::DeviceKey;
    use tokio::task::JoinSet;

    use super::*;

    const OWNER: &str = "owner";

    async fn setup() -> (tempfile::TempDir, Arc<Db>, String) {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Db::open(None, dir.path()).await.unwrap());
        let token = db.new_owner_token(Duration::from_secs(60)).await.unwrap();
        let key = DeviceKey::generate().public().encode();
        let summary = db
            .create_community(&token, &key, "Book club", OWNER)
            .await
            .unwrap();
        (dir, db, summary.id)
    }

    async fn invite(db: &Db, community: &str, max_uses: Option<u32>) -> String {
        db.create_invite(community, OWNER, max_uses, None)
            .await
            .unwrap()
            .code
    }

    async fn general(db: &Db, community: &str) -> String {
        let (id,): (String,) = sqlx::query_as("SELECT id FROM channels WHERE community = $1")
            .bind(community)
            .fetch_one(db.pool())
            .await
            .unwrap();
        id
    }

    async fn member_count(db: &Db, community: &str) -> i64 {
        db.summary(community).await.unwrap().members as i64
    }

    async fn all_events(db: &Db, community: &str) -> Vec<LiveEvent> {
        db.events_after(0, &[community.to_string()], 100_000)
            .await
            .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn names_set_at_once_all_go_through() {
        let (_dir, db, community) = setup().await;
        let code = invite(&db, &community, None).await;
        let mut asks = JoinSet::new();
        for n in 0..12 {
            let (db, code) = (db.clone(), code.clone());
            asks.spawn(async move {
                let who = format!("person-{n}");
                db.join(&code, &who, ShownStatus::ONLINE)
                    .await
                    .map_err(|e| format!("{e:?}"))?;
                for turn in 0..10 {
                    db.set_profile(&who, &format!("Name {turn}"), None, ShownStatus::ONLINE)
                        .await
                        .map_err(|e| format!("{e:?}"))?;
                }
                Ok::<_, String>(())
            });
        }
        while let Some(done) = asks.join_next().await {
            done.unwrap().unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_invite_with_a_limit_is_used_no_more_than_that() {
        let (_dir, db, community) = setup().await;
        let code = invite(&db, &community, Some(3)).await;
        let mut set = JoinSet::new();
        for i in 0..20 {
            let (db, code) = (db.clone(), code.clone());
            set.spawn(async move {
                db.join(&code, &format!("guest{i}"), ShownStatus::ONLINE)
                    .await
            });
        }
        let mut joined = 0;
        while let Some(done) = set.join_next().await {
            match done.unwrap() {
                Ok((_, Some(_))) => joined += 1,
                Ok((_, None)) => panic!("nobody was in already"),
                Err(Fail::Refused(Code::Expired, _)) => {}
                Err(_) => panic!("only used-up refusals expected"),
            }
        }
        assert_eq!(joined, 3);
        assert_eq!(member_count(&db, &community).await, 4);
        let (uses,): (i64,) = sqlx::query_as("SELECT uses FROM invites WHERE code = $1")
            .bind(&code)
            .fetch_one(db.pool())
            .await
            .unwrap();
        assert_eq!(uses, 3);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_same_person_joining_twice_at_once_joins_once() {
        let (_dir, db, community) = setup().await;
        let code = invite(&db, &community, Some(1)).await;
        let mut set = JoinSet::new();
        for _ in 0..8 {
            let (db, code) = (db.clone(), code.clone());
            set.spawn(async move { db.join(&code, "carol", ShownStatus::ONLINE).await });
        }
        let mut new = 0;
        while let Some(done) = set.join_next().await {
            // Every request is answered with the community: never an error,
            // and never a second use of the invite.
            let (_, event) = done.unwrap().unwrap_or_else(|_| panic!("a request failed"));
            new += event.is_some() as i32;
        }
        assert_eq!(new, 1);
        assert_eq!(member_count(&db, &community).await, 2);
        let joins = all_events(&db, &community)
            .await
            .iter()
            .filter(|e| matches!(e.event, EventKind::MemberJoined { .. }))
            .count();
        assert_eq!(joins, 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_ban_and_a_join_at_once_never_leave_a_banned_member() {
        let (_dir, db, community) = setup().await;
        let code = invite(&db, &community, None).await;
        for round in 0..25 {
            let who = format!("guest{round}");
            let (a, b) = (db.clone(), db.clone());
            let (join_code, join_who) = (code.clone(), who.clone());
            let (c, ban_who) = (community.clone(), who.clone());
            let joining =
                tokio::spawn(
                    async move { a.join(&join_code, &join_who, ShownStatus::ONLINE).await },
                );
            let banning = tokio::spawn(async move { b.remove(&c, OWNER, &ban_who, true).await });
            let _ = joining.await.unwrap();
            assert!(banning.await.unwrap().is_ok());
            assert!(
                db.role(&community, &who).await.unwrap().is_none(),
                "{who} is banned but a member (round {round})"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn leaving_twice_at_once_is_one_event() {
        let (_dir, db, community) = setup().await;
        let code = invite(&db, &community, None).await;
        db.join(&code, "dave", ShownStatus::ONLINE).await.unwrap();
        let mut set = JoinSet::new();
        for _ in 0..6 {
            let (db, community) = (db.clone(), community.clone());
            set.spawn(async move { db.leave(&community, "dave").await.is_ok() });
        }
        let mut left = 0;
        while let Some(done) = set.join_next().await {
            left += done.unwrap() as i32;
        }
        assert_eq!(left, 1);
        let events = all_events(&db, &community)
            .await
            .iter()
            .filter(|e| matches!(e.event, EventKind::MemberLeft { .. }))
            .count();
        assert_eq!(events, 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_same_message_sent_twice_at_once_is_posted_once() {
        let (_dir, db, community) = setup().await;
        let channel = general(&db, &community).await;
        let mut set = JoinSet::new();
        for _ in 0..10 {
            let (db, channel) = (db.clone(), channel.clone());
            set.spawn(async move {
                db.send(&channel, OWNER, "hello", "n1", None, &[], &[])
                    .await
            });
        }
        let (mut ids, mut events) = (HashSet::new(), 0);
        while let Some(done) = set.join_next().await {
            let (message, event) = done
                .unwrap()
                .unwrap_or_else(|_| panic!("a retry must be answered, not fail"));
            ids.insert(message.id);
            events += event.is_some() as i32;
        }
        assert_eq!(ids.len(), 1);
        assert_eq!(events, 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn messages_posted_at_once_have_one_order_and_none_are_lost() {
        let (_dir, db, community) = setup().await;
        let channel = general(&db, &community).await;
        let mut set = JoinSet::new();
        for i in 0..40 {
            let (db, channel) = (db.clone(), channel.clone());
            set.spawn(async move {
                db.send(
                    &channel,
                    OWNER,
                    &format!("m{i}"),
                    &format!("n{i}"),
                    None,
                    &[],
                    &[],
                )
                .await
                .unwrap_or_else(|_| panic!("send failed"))
            });
        }
        while set.join_next().await.is_some() {}
        // The order people read in...
        let (page, _) = db.messages(&channel, OWNER, None, 100).await.unwrap();
        assert_eq!(page.len(), 40);
        let read_ids: Vec<String> = page.iter().rev().map(|m| m.id.clone()).collect();
        // ...is the order the events were numbered in, and no two messages
        // share a time.
        let events: Vec<String> = all_events(&db, &community)
            .await
            .into_iter()
            .filter_map(|e| match e.event {
                EventKind::MessageNew { message } => Some(message.id),
                _ => None,
            })
            .collect();
        assert_eq!(events, read_ids);
        let times: HashSet<i64> = page.iter().map(|m| m.sent_at).collect();
        assert_eq!(times.len(), 40);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn someone_removed_while_posting_cant_post_after_it() {
        for round in 0..10 {
            let (_dir, db, community) = setup().await;
            let channel = general(&db, &community).await;
            let code = invite(&db, &community, None).await;
            db.join(&code, "erin", ShownStatus::ONLINE).await.unwrap();
            let mut set = JoinSet::new();
            for i in 0..10 {
                let (db, channel) = (db.clone(), channel.clone());
                set.spawn(async move {
                    let _ = db
                        .send(&channel, "erin", "hi", &format!("n{i}"), None, &[], &[])
                        .await;
                });
            }
            let (db2, c2) = (db.clone(), community.clone());
            set.spawn(async move {
                db2.remove(&c2, OWNER, "erin", false).await.unwrap();
            });
            while set.join_next().await.is_some() {}
            let mut removed = false;
            for e in all_events(&db, &community).await {
                match e.event {
                    EventKind::MemberLeft { .. } => removed = true,
                    EventKind::MessageNew { .. } => {
                        assert!(!removed, "a message after the removal (round {round})")
                    }
                    _ => {}
                }
            }
            assert!(removed);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn channels_created_at_once_get_their_own_places() {
        let (_dir, db, community) = setup().await;
        let mut set = JoinSet::new();
        for i in 0..12 {
            let (db, community) = (db.clone(), community.clone());
            set.spawn(async move {
                db.create_channel(&community, OWNER, &format!("c{i}"), ChannelKind::Text, None)
                    .await
                    .unwrap_or_else(|_| panic!("create failed"));
            });
        }
        while set.join_next().await.is_some() {}
        let positions: Vec<(i64,)> =
            sqlx::query_as("SELECT position FROM channels WHERE community = $1 ORDER BY position")
                .bind(&community)
                .fetch_all(db.pool())
                .await
                .unwrap();
        let positions: Vec<i64> = positions.into_iter().map(|(p,)| p).collect();
        assert_eq!(positions, (0..13).collect::<Vec<_>>());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn event_numbers_are_unique_and_without_gaps() {
        let (_dir, db, community) = setup().await;
        let channel = general(&db, &community).await;
        let mut set = JoinSet::new();
        for i in 0..30 {
            let (db, community, channel) = (db.clone(), community.clone(), channel.clone());
            set.spawn(async move {
                let done = if i % 3 == 0 {
                    db.create_category(&community, OWNER, &format!("k{i}"))
                        .await
                        .map(|_| ())
                } else {
                    db.send(&channel, OWNER, "x", &format!("n{i}"), None, &[], &[])
                        .await
                        .map(|_| ())
                };
                assert!(done.is_ok(), "a change failed");
            });
        }
        while set.join_next().await.is_some() {}
        let ids: Vec<u64> = all_events(&db, &community)
            .await
            .iter()
            .map(|e| e.id)
            .collect();
        let mut sorted = ids.clone();
        sorted.sort();
        sorted.dedup();
        assert_eq!(ids, sorted);
        // 10 categories (two events each) and 20 messages.
        assert_eq!(ids.len(), 40);
        assert_eq!(ids.last().unwrap() - ids.first().unwrap() + 1, 40);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_channel_deleted_while_being_posted_in_is_refused_not_broken() {
        let (_dir, db, community) = setup().await;
        let (channel, _) = db
            .create_channel(&community, OWNER, "extra", ChannelKind::Text, None)
            .await
            .unwrap();
        let mut set = JoinSet::new();
        for i in 0..10 {
            let (db, id) = (db.clone(), channel.id.clone());
            set.spawn(async move {
                match db
                    .send(&id, OWNER, "hi", &format!("n{i}"), None, &[], &[])
                    .await
                {
                    Ok(_) | Err(Fail::Refused(Code::NotFound, _)) => {}
                    Err(_) => panic!("only a refusal is fine"),
                }
            });
        }
        let (db2, id) = (db.clone(), channel.id.clone());
        set.spawn(async move {
            assert!(db2.delete_channel(&id, OWNER).await.is_ok());
        });
        while set.join_next().await.is_some() {}
        let (left,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM messages WHERE channel = $1")
            .bind(&channel.id)
            .fetch_one(db.pool())
            .await
            .unwrap();
        assert_eq!(left, 0);
    }
}

#[cfg(test)]
mod profiles {
    use std::time::Duration;

    use selfchat_proto::identity::DeviceKey;

    use super::*;

    const OWNER: &str = "owner";

    async fn setup() -> (tempfile::TempDir, Db, String) {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(None, dir.path()).await.unwrap();
        let token = db.new_owner_token(Duration::from_secs(60)).await.unwrap();
        let key = DeviceKey::generate().public().encode();
        let summary = db
            .create_community(&token, &key, "Book club", OWNER)
            .await
            .unwrap();
        (dir, db, summary.id)
    }

    async fn member(db: &Db, community: &str, identity: &str) -> Member {
        db.snapshot(community, OWNER, &|_| ShownStatus::OFFLINE)
            .await
            .unwrap()
            .members
            .into_iter()
            .find(|m| m.identity == identity)
            .unwrap()
    }

    #[tokio::test]
    async fn a_member_sets_and_changes_their_name_and_others_see_it() {
        let (_dir, db, community) = setup().await;
        let code = db
            .create_invite(&community, OWNER, None, None)
            .await
            .unwrap()
            .code;
        db.join(&code, "bob", ShownStatus::ONLINE).await.unwrap();
        assert_eq!(
            member(&db, &community, "bob").await.name,
            "",
            "not invented before it's set"
        );

        let events = db
            .set_profile(
                "bob",
                "  Bob   Smith ",
                Some("#7cb8ff"),
                ShownStatus::ONLINE,
            )
            .await
            .unwrap();
        assert_eq!(events.len(), 1);
        assert!(
            matches!(&events[0].event, EventKind::MemberUpdated { member } if member.name == "Bob Smith")
        );
        let bob = member(&db, &community, "bob").await;
        assert_eq!(
            (bob.name.as_str(), bob.name_color.as_deref()),
            ("Bob Smith", Some("#7cb8ff"))
        );

        // The same again changes nothing.
        assert!(db
            .set_profile("bob", "Bob Smith", Some("#7cb8ff"), ShownStatus::ONLINE)
            .await
            .unwrap()
            .is_empty());

        db.set_profile("bob", "Robert", None, ShownStatus::ONLINE)
            .await
            .unwrap();
        let bob = member(&db, &community, "bob").await;
        assert_eq!((bob.name.as_str(), bob.name_color), ("Robert", None));
        // Only Bob's own entry changed.
        assert_eq!(member(&db, &community, OWNER).await.name, "");
    }

    #[tokio::test]
    async fn a_name_set_before_joining_comes_with_the_join() {
        let (_dir, db, community) = setup().await;
        db.set_profile("carol", "Carol", None, ShownStatus::ONLINE)
            .await
            .unwrap();
        let code = db
            .create_invite(&community, OWNER, None, None)
            .await
            .unwrap()
            .code;
        let (_, event) = db.join(&code, "carol", ShownStatus::ONLINE).await.unwrap();
        assert!(
            matches!(event.unwrap().event, EventKind::MemberJoined { member } if member.name == "Carol")
        );
    }

    #[tokio::test]
    async fn names_too_long_or_on_several_lines_and_bad_colours_are_refused() {
        let (_dir, db, _) = setup().await;
        let long = "a".repeat(limits::MEMBER_NAME + 1);
        assert!(matches!(
            db.set_profile("bob", &long, None, ShownStatus::ONLINE)
                .await,
            Err(Fail::Refused(Code::Invalid, _))
        ));
        assert!(matches!(
            db.set_profile("bob", "Bob\u{7}", None, ShownStatus::ONLINE)
                .await,
            Err(Fail::Refused(Code::Invalid, _))
        ));
        assert!(matches!(
            db.set_profile("bob", "Bob", Some("red"), ShownStatus::ONLINE)
                .await,
            Err(Fail::Refused(Code::Invalid, _))
        ));
    }

    #[tokio::test]
    async fn an_invite_that_stopped_working_says_why() {
        let (_dir, db, community) = setup().await;
        let once = db
            .create_invite(&community, OWNER, Some(1), None)
            .await
            .unwrap()
            .code;
        db.join(&once, "bob", ShownStatus::ONLINE).await.unwrap();
        let Err(Fail::Refused(Code::Expired, used_up)) =
            db.join(&once, "carol", ShownStatus::ONLINE).await
        else {
            panic!()
        };
        assert!(used_up.contains("used as many times"));
        let Err(Fail::Refused(Code::Expired, preview)) = db.preview_invite(&once).await else {
            panic!()
        };
        assert_eq!(preview, used_up);

        let revoked = db
            .create_invite(&community, OWNER, None, None)
            .await
            .unwrap()
            .code;
        db.revoke_invite(&community, &revoked, OWNER).await.unwrap();
        let Err(Fail::Refused(Code::Expired, off)) =
            db.join(&revoked, "carol", ShownStatus::ONLINE).await
        else {
            panic!()
        };
        assert!(off.contains("turned off"));
    }
}
