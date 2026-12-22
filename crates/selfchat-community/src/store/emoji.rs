//! A community's own emoji: a name and a small picture. The picture's bytes
//! are kept like a file's (see [`crate::files`]) under the emoji's `file`
//! id; any member of the community may download it.

use selfchat_proto::community::{
    limits, valid_emoji_name, CommunityEmoji, CommunityErrorCode as Code, EventKind, LiveEvent,
    Permission,
};
use sqlx::{Acquire, AnyConnection};

use super::{lock_community, new_id, now_ms, record, refuse, Outcome};
use crate::access::{require, At};
use crate::db::Db;

/// The picture types an emoji may have.
const MIMES: &[&str] = &["image/png", "image/gif", "image/webp"];

type EmojiRow = (String, String, String, String);
const EMOJI_COLUMNS: &str = "id, name, file, mime";

fn emoji_from((id, name, file, mime): EmojiRow) -> CommunityEmoji {
    CommunityEmoji {
        id,
        name,
        file,
        mime,
    }
}

/// A community's emoji, by name.
pub(super) async fn emoji_in(
    conn: &mut AnyConnection,
    community: &str,
) -> Outcome<Vec<CommunityEmoji>> {
    let rows: Vec<EmojiRow> = sqlx::query_as(super::sql(format!(
        "SELECT {EMOJI_COLUMNS} FROM emoji WHERE community = $1 ORDER BY name, id"
    )))
    .bind(community)
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows.into_iter().map(emoji_from).collect())
}

async fn emoji_changed(conn: &mut AnyConnection, community: &str) -> Outcome<LiveEvent> {
    let emoji = emoji_in(conn, community).await?;
    record(conn, community, EventKind::EmojiChanged { emoji }).await
}

fn check_name(name: &str) -> Outcome<()> {
    if valid_emoji_name(name) {
        Ok(())
    } else {
        refuse(
            Code::Invalid,
            "An emoji's name is 2 to 32 lowercase letters, digits or underscores.",
        )
    }
}

/// Everything about a new emoji that can be checked inside a transaction.
async fn check_add(
    conn: &mut AnyConnection,
    community: &str,
    by: &str,
    name: &str,
    mime: &str,
    size: u64,
) -> Outcome<()> {
    require(
        conn,
        community,
        by,
        At::Community,
        Permission::ManageEmoji,
        "You can't change this community's emoji.",
    )
    .await?;
    check_name(name)?;
    if !MIMES.contains(&mime) {
        return refuse(Code::Invalid, "An emoji's picture is a PNG, GIF or WebP.");
    }
    if size == 0 || size > limits::EMOJI_FILE {
        return refuse(Code::Invalid, "An emoji's picture can be up to 256 KB.");
    }
    let (count, same): (i64, i64) = sqlx::query_as(
        "SELECT COUNT(*), COALESCE(SUM(CASE WHEN name = $2 THEN 1 ELSE 0 END), 0) FROM emoji WHERE community = $1",
    )
    .bind(community)
    .bind(name)
    .fetch_one(&mut *conn)
    .await?;
    if same > 0 {
        return refuse(Code::Invalid, "There's already an emoji with that name.");
    }
    if count as usize >= limits::EMOJI {
        return refuse(Code::Invalid, "This community has as many emoji as it can.");
    }
    Ok(())
}

impl Db {
    /// Checks a new emoji before its picture arrives.
    pub async fn check_emoji(
        &self,
        community: &str,
        by: &str,
        name: &str,
        mime: &str,
        size: u64,
    ) -> Outcome<()> {
        let mut conn = self.pool().acquire().await?;
        check_add(
            &mut conn,
            community,
            by,
            name,
            &mime.trim().to_ascii_lowercase(),
            size,
        )
        .await
    }

    /// Adds an emoji whose picture has arrived as file `file`.
    pub async fn add_emoji(
        &self,
        community: &str,
        by: &str,
        file: &str,
        name: &str,
        mime: &str,
        size: u64,
    ) -> Outcome<(CommunityEmoji, LiveEvent)> {
        let mime = mime.trim().to_ascii_lowercase();
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, community).await?;
        check_add(conn, community, by, name, &mime, size).await?;
        let emoji = CommunityEmoji {
            id: new_id(),
            name: name.into(),
            file: file.into(),
            mime,
        };
        sqlx::query(
            "INSERT INTO emoji (id, community, name, file, mime, size, created_by, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        )
        .bind(&emoji.id)
        .bind(community)
        .bind(&emoji.name)
        .bind(&emoji.file)
        .bind(&emoji.mime)
        .bind(size as i64)
        .bind(by)
        .bind(now_ms())
        .execute(&mut *conn)
        .await?;
        let event = emoji_changed(conn, community).await?;
        tx.commit().await?;
        Ok((emoji, event))
    }

    /// The community an emoji is in.
    async fn emoji_community(&self, emoji: &str) -> Outcome<String> {
        let row: Option<(String,)> = sqlx::query_as("SELECT community FROM emoji WHERE id = $1")
            .bind(emoji)
            .fetch_optional(self.pool())
            .await?;
        match row {
            Some((community,)) => Ok(community),
            None => refuse(Code::NotFound, "There's no such emoji."),
        }
    }

    /// Gives an emoji another name.
    pub async fn rename_emoji(
        &self,
        emoji: &str,
        by: &str,
        name: &str,
    ) -> Outcome<(CommunityEmoji, LiveEvent)> {
        let community = self.emoji_community(emoji).await?;
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, &community).await?;
        require(
            conn,
            &community,
            by,
            At::Community,
            Permission::ManageEmoji,
            "You can't change this community's emoji.",
        )
        .await?;
        check_name(name)?;
        let rows: Vec<EmojiRow> = sqlx::query_as(super::sql(format!(
            "SELECT {EMOJI_COLUMNS} FROM emoji WHERE community = $1 AND (id = $2 OR name = $3)"
        )))
        .bind(&community)
        .bind(emoji)
        .bind(name)
        .fetch_all(&mut *conn)
        .await?;
        let Some(mut found) = rows.iter().find(|r| r.0 == emoji).cloned() else {
            return refuse(Code::NotFound, "There's no such emoji.");
        };
        if rows.iter().any(|r| r.0 != emoji) {
            return refuse(Code::Invalid, "There's already an emoji with that name.");
        }
        sqlx::query("UPDATE emoji SET name = $1 WHERE id = $2")
            .bind(name)
            .bind(emoji)
            .execute(&mut *conn)
            .await?;
        found.1 = name.into();
        let event = emoji_changed(conn, &community).await?;
        tx.commit().await?;
        Ok((emoji_from(found), event))
    }

    /// Removes an emoji. The picture's bytes go when the files folder is
    /// next tidied ([`crate::files::Files::sweep`]), or at once if the caller
    /// deletes them (the file id comes back).
    pub async fn remove_emoji(&self, emoji: &str, by: &str) -> Outcome<(String, LiveEvent)> {
        let community = self.emoji_community(emoji).await?;
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, &community).await?;
        require(
            conn,
            &community,
            by,
            At::Community,
            Permission::ManageEmoji,
            "You can't change this community's emoji.",
        )
        .await?;
        let file: Option<(String,)> =
            sqlx::query_as("SELECT file FROM emoji WHERE id = $1 AND community = $2")
                .bind(emoji)
                .bind(&community)
                .fetch_optional(&mut *conn)
                .await?;
        let Some((file,)) = file else {
            return refuse(Code::NotFound, "There's no such emoji.");
        };
        sqlx::query("DELETE FROM emoji WHERE id = $1")
            .bind(emoji)
            .execute(&mut *conn)
            .await?;
        let event = emoji_changed(conn, &community).await?;
        tx.commit().await?;
        Ok((file, event))
    }

    /// An emoji's picture as a file, for anyone in its community.
    pub(super) async fn emoji_file_for(
        &self,
        id: &str,
        by: &str,
    ) -> Outcome<Option<selfchat_proto::community::CommunityFile>> {
        let row: Option<(String, String, String, i64, String)> =
            sqlx::query_as("SELECT file, name, mime, size, community FROM emoji WHERE file = $1")
                .bind(id)
                .fetch_optional(self.pool())
                .await?;
        let Some((file, name, mime, size, community)) = row else {
            return Ok(None);
        };
        if self.role(&community, by).await?.is_none() {
            return refuse(Code::NotFound, "There's no such file.");
        }
        Ok(Some(selfchat_proto::community::CommunityFile {
            id: file,
            name,
            mime,
            size: size.max(0) as u64,
            width: None,
            height: None,
        }))
    }

    /// Whether a file id is an emoji's picture.
    pub(super) async fn is_emoji_file(&self, id: &str) -> Outcome<bool> {
        let row: Option<(String,)> = sqlx::query_as("SELECT id FROM emoji WHERE file = $1")
            .bind(id)
            .fetch_optional(self.pool())
            .await?;
        Ok(row.is_some())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use selfchat_proto::dm::ShownStatus;
    use selfchat_proto::identity::DeviceKey;

    use super::super::{Fail, Shows};
    use super::*;

    const OWNER: &str = "owner";
    const NOBODY: Shows = &|_| ShownStatus::OFFLINE;

    /// A community with Bob (who may manage emoji, by a role) and Carol
    /// (who may not).
    async fn setup() -> (tempfile::TempDir, Db, String) {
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
        let (role, _) = db
            .create_role(
                &community,
                OWNER,
                "artists",
                None,
                &[Permission::ManageEmoji],
            )
            .await
            .unwrap();
        db.set_member_roles(&community, OWNER, "bob", &[role.id], NOBODY)
            .await
            .unwrap();
        (dir, db, community)
    }

    fn refused<T: std::fmt::Debug>(outcome: Outcome<T>) -> Code {
        match outcome {
            Err(Fail::Refused(code, _)) => code,
            other => panic!("expected a refusal, got {other:?}"),
        }
    }

    async fn add(
        db: &Db,
        community: &str,
        by: &str,
        name: &str,
    ) -> Outcome<(CommunityEmoji, LiveEvent)> {
        let file = crate::store::new_id();
        db.check_emoji(community, by, name, "image/png", 10).await?;
        db.add_emoji(community, by, &file, name, "image/png", 10)
            .await
    }

    #[tokio::test]
    async fn emoji_are_added_renamed_and_removed_with_an_event_each_time() {
        let (_dir, db, community) = setup().await;
        let (wave, event) = add(&db, &community, "bob", "wave").await.unwrap();
        assert!(matches!(&event.event, EventKind::EmojiChanged { emoji } if emoji.len() == 1));
        add(&db, &community, OWNER, "arrow_2").await.unwrap();
        let state = db
            .snapshot(&community, "carol", &|_| ShownStatus::OFFLINE)
            .await
            .unwrap();
        let names: Vec<_> = state.emoji.iter().map(|e| e.name.as_str()).collect();
        assert_eq!(names, ["arrow_2", "wave"]);

        let (renamed, event) = db.rename_emoji(&wave.id, "bob", "hello").await.unwrap();
        assert_eq!(
            (renamed.name.as_str(), renamed.file.as_str()),
            ("hello", wave.file.as_str())
        );
        assert!(
            matches!(&event.event, EventKind::EmojiChanged { emoji } if emoji.iter().any(|e| e.name == "hello"))
        );

        let (file, event) = db.remove_emoji(&wave.id, OWNER).await.unwrap();
        assert_eq!(file, wave.file);
        assert!(matches!(&event.event, EventKind::EmojiChanged { emoji } if emoji.len() == 1));
        assert_eq!(
            refused(db.remove_emoji(&wave.id, OWNER).await),
            Code::NotFound
        );
        assert_eq!(
            refused(db.rename_emoji(&wave.id, OWNER, "again").await),
            Code::NotFound
        );
    }

    #[tokio::test]
    async fn only_people_who_manage_emoji_change_them() {
        let (_dir, db, community) = setup().await;
        assert_eq!(
            refused(add(&db, &community, "carol", "wave").await),
            Code::NotAllowed
        );
        assert_eq!(
            refused(add(&db, &community, "stranger", "wave").await),
            Code::NotFound
        );
        let (wave, _) = add(&db, &community, "bob", "wave").await.unwrap();
        assert_eq!(
            refused(db.rename_emoji(&wave.id, "carol", "no").await),
            Code::NotAllowed
        );
        assert_eq!(
            refused(db.remove_emoji(&wave.id, "carol").await),
            Code::NotAllowed
        );
        // Someone outside the community can't tell it exists.
        assert_eq!(
            refused(db.remove_emoji(&wave.id, "stranger").await),
            Code::NotFound
        );
    }

    #[tokio::test]
    async fn names_pictures_and_counts_follow_the_rules() {
        let (_dir, db, community) = setup().await;
        for bad in ["a", "Wave", "wa ve", "wa-ve", &"x".repeat(33)] {
            assert_eq!(
                refused(add(&db, &community, OWNER, bad).await),
                Code::Invalid,
                "{bad}"
            );
        }
        add(&db, &community, OWNER, "wave").await.unwrap();
        assert_eq!(
            refused(add(&db, &community, OWNER, "wave").await),
            Code::Invalid
        );
        let (other, _) = add(&db, &community, OWNER, "other").await.unwrap();
        assert_eq!(
            refused(db.rename_emoji(&other.id, OWNER, "wave").await),
            Code::Invalid
        );
        assert_eq!(
            refused(db.rename_emoji(&other.id, OWNER, "Bad").await),
            Code::Invalid
        );
        // Pictures: PNG, GIF or WebP, not empty, at most 256 KB.
        for (mime, size) in [
            ("image/jpeg", 10),
            ("text/plain", 10),
            ("image/png", 0),
            ("image/png", limits::EMOJI_FILE + 1),
        ] {
            assert_eq!(
                refused(db.check_emoji(&community, OWNER, "fine", mime, size).await),
                Code::Invalid,
                "{mime} {size}"
            );
        }
        db.check_emoji(&community, OWNER, "fine", "image/gif", limits::EMOJI_FILE)
            .await
            .unwrap();
        db.check_emoji(&community, OWNER, "fine", "image/webp", 1)
            .await
            .unwrap();
        // The most a community can have.
        for i in 2..limits::EMOJI {
            add(&db, &community, OWNER, &format!("e{i:03}"))
                .await
                .unwrap();
        }
        assert_eq!(
            refused(add(&db, &community, OWNER, "one_more").await),
            Code::Invalid
        );
        let state = db
            .snapshot(&community, OWNER, &|_| ShownStatus::OFFLINE)
            .await
            .unwrap();
        assert_eq!(state.emoji.len(), limits::EMOJI);
    }

    #[tokio::test]
    async fn an_emoji_file_is_for_every_member_and_nobody_else() {
        let (_dir, db, community) = setup().await;
        let (wave, _) = add(&db, &community, "bob", "wave").await.unwrap();
        let file = db.file_for(&wave.file, "carol").await.unwrap();
        assert_eq!(
            (file.id.as_str(), file.mime.as_str()),
            (wave.file.as_str(), "image/png")
        );
        assert_eq!(
            refused(db.file_for(&wave.file, "stranger").await),
            Code::NotFound
        );
        assert!(
            db.file_exists(&wave.file).await.unwrap(),
            "swept files keep emoji"
        );
        db.remove_emoji(&wave.id, "bob").await.unwrap();
        assert!(!db.file_exists(&wave.file).await.unwrap());
    }
}
