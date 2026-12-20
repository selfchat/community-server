//! A community's picture and banner. Their bytes are kept like a file's
//! (see [`crate::files`]); any member of the community may download them.

use selfchat_proto::community::{
    limits, CommunityErrorCode as Code, CommunityFile, EventKind, LiveEvent, Permission,
    PictureKind,
};
use sqlx::{Acquire, AnyConnection};

use super::{lock_community, record, refuse, summary_in, Outcome};
use crate::access::{require, At};
use crate::db::Db;

/// The picture types a community's picture or banner may have.
const MIMES: &[&str] = &["image/png", "image/jpeg", "image/webp"];

fn kind_text(kind: PictureKind) -> &'static str {
    match kind {
        PictureKind::Picture => "picture",
        PictureKind::Banner => "banner",
    }
}

/// A community's picture and banner, as file ids.
pub(super) async fn pictures_in(
    conn: &mut AnyConnection,
    community: &str,
) -> Outcome<(Option<String>, Option<String>)> {
    let rows: Vec<(String, String)> =
        sqlx::query_as("SELECT kind, file FROM community_pictures WHERE community = $1")
            .bind(community)
            .fetch_all(&mut *conn)
            .await?;
    let of = |kind| {
        rows.iter()
            .find(|(k, _)| k == kind_text(kind))
            .map(|(_, file)| file.clone())
    };
    Ok((of(PictureKind::Picture), of(PictureKind::Banner)))
}

async fn may_change(conn: &mut AnyConnection, community: &str, by: &str) -> Outcome<()> {
    require(
        conn,
        community,
        by,
        At::Community,
        Permission::ManageCommunity,
        "You can't change this community.",
    )
    .await?;
    Ok(())
}

/// The type to keep, refusing pictures that are too big or another type.
fn check(kind: PictureKind, mime: &str, size: u64) -> Outcome<String> {
    let mime = mime.trim().to_ascii_lowercase();
    if !MIMES.contains(&mime.as_str()) {
        return refuse(Code::Invalid, "Choose a PNG, JPEG or WebP picture.");
    }
    let (most, message) = match kind {
        PictureKind::Picture => (
            limits::PICTURE_FILE,
            "A community's picture can be up to 1 MB.",
        ),
        PictureKind::Banner => (
            limits::BANNER_FILE,
            "A community's banner can be up to 4 MB.",
        ),
    };
    if size == 0 || size > most {
        return refuse(Code::Invalid, message);
    }
    Ok(mime)
}

/// Takes a kind of picture away, returning the file it had.
async fn take_old(
    conn: &mut AnyConnection,
    community: &str,
    kind: PictureKind,
) -> Outcome<Option<String>> {
    let old: Option<(String,)> =
        sqlx::query_as("SELECT file FROM community_pictures WHERE community = $1 AND kind = $2")
            .bind(community)
            .bind(kind_text(kind))
            .fetch_optional(&mut *conn)
            .await?;
    sqlx::query("DELETE FROM community_pictures WHERE community = $1 AND kind = $2")
        .bind(community)
        .bind(kind_text(kind))
        .execute(&mut *conn)
        .await?;
    Ok(old.map(|(file,)| file))
}

impl Db {
    /// Checks a new picture or banner before its bytes arrive.
    pub async fn check_picture(
        &self,
        community: &str,
        by: &str,
        kind: PictureKind,
        mime: &str,
        size: u64,
    ) -> Outcome<()> {
        let mut conn = self.pool().acquire().await?;
        may_change(&mut conn, community, by).await?;
        check(kind, mime, size)?;
        Ok(())
    }

    /// Makes the file `file`, whose bytes have arrived, the community's
    /// picture or banner. Returns the file it replaces, to delete.
    pub async fn set_picture(
        &self,
        community: &str,
        by: &str,
        kind: PictureKind,
        file: &str,
        mime: &str,
        size: u64,
    ) -> Outcome<(Option<String>, LiveEvent)> {
        let mime = check(kind, mime, size)?;
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, community).await?;
        may_change(conn, community, by).await?;
        let old = take_old(conn, community, kind).await?;
        sqlx::query("INSERT INTO community_pictures (community, kind, file, mime, size) VALUES ($1, $2, $3, $4, $5)")
            .bind(community)
            .bind(kind_text(kind))
            .bind(file)
            .bind(&mime)
            .bind(size as i64)
            .execute(&mut *conn)
            .await?;
        let summary = summary_in(conn, community).await?;
        let event = record(conn, community, EventKind::CommunityUpdated { summary }).await?;
        tx.commit().await?;
        Ok((old, event))
    }

    /// Takes the community's picture or banner away. Returns its file, to
    /// delete; nothing changes when there wasn't one.
    pub async fn remove_picture(
        &self,
        community: &str,
        by: &str,
        kind: PictureKind,
    ) -> Outcome<Option<(String, LiveEvent)>> {
        let mut tx = self.change().await?;
        let conn = tx.acquire().await?;
        lock_community(conn, community).await?;
        may_change(conn, community, by).await?;
        let Some(old) = take_old(conn, community, kind).await? else {
            return Ok(None);
        };
        let summary = summary_in(conn, community).await?;
        let event = record(conn, community, EventKind::CommunityUpdated { summary }).await?;
        tx.commit().await?;
        Ok(Some((old, event)))
    }

    /// A picture or banner as a file, for anyone in its community.
    pub(super) async fn picture_file_for(
        &self,
        id: &str,
        by: &str,
    ) -> Outcome<Option<CommunityFile>> {
        let row: Option<(String, String, i64, String)> = sqlx::query_as(
            "SELECT kind, mime, size, community FROM community_pictures WHERE file = $1",
        )
        .bind(id)
        .fetch_optional(self.pool())
        .await?;
        let Some((kind, mime, size, community)) = row else {
            return Ok(None);
        };
        if self.role(&community, by).await?.is_none() {
            return refuse(Code::NotFound, "There's no such file.");
        }
        Ok(Some(CommunityFile {
            id: id.into(),
            name: kind,
            mime,
            size: size.max(0) as u64,
            width: None,
            height: None,
        }))
    }

    /// Whether a file id is a community's picture or banner.
    pub(super) async fn is_picture_file(&self, id: &str) -> Outcome<bool> {
        let row: Option<(String,)> =
            sqlx::query_as("SELECT kind FROM community_pictures WHERE file = $1")
                .bind(id)
                .fetch_optional(self.pool())
                .await?;
        Ok(row.is_some())
    }
}
