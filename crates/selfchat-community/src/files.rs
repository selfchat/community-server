//! Files in channel messages: their bytes, kept in the data folder's
//! `files/` under each file's id. What each file is (its name, type, size
//! and message) is in the database ([`crate::store`]).
//!
//! An upload is written to `<id>.part`, and renamed ([`Files::keep`]) once
//! every byte has arrived and the database has it, so a file that's there
//! is always whole and never swept away half-recorded. [`Files::sweep`] throws
//! away uploads no message took within a day and the bytes of files whose
//! message or channel was deleted.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use iroh::endpoint::{RecvStream, SendStream};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::db::Db;

/// How long the next piece of an upload may take to arrive.
const PIECE_TIMEOUT: Duration = Duration::from_secs(30);
/// Bytes read or sent at a time.
const PIECE: usize = 64 * 1024;

pub struct Files {
    dir: PathBuf,
}

impl Files {
    /// Files kept in `dir` (made if it isn't there).
    pub fn new(dir: impl Into<PathBuf>) -> Result<Self> {
        let dir = dir.into();
        std::fs::create_dir_all(&dir)
            .with_context(|| format!("couldn't make the files folder {}", dir.display()))?;
        Ok(Self { dir })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Where a file's bytes are. Ids are base64url, so they're safe names.
    fn path(&self, id: &str) -> Option<PathBuf> {
        let safe = !id.is_empty()
            && id.len() <= 64
            && id
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
        safe.then(|| self.dir.join(id))
    }

    /// Reads exactly `size` bytes of an upload from the stream into
    /// `<id>.part`. Nothing is kept if they don't all arrive.
    pub async fn receive(&self, id: &str, recv: &mut RecvStream, size: u64) -> Result<()> {
        let Some(path) = self.path(id) else {
            bail!("not a file id")
        };
        let part = path.with_extension("part");
        let result = async {
            let mut out = tokio::fs::File::create(&part).await?;
            let mut left = size;
            let mut buf = vec![0u8; PIECE];
            while left > 0 {
                let want = (left as usize).min(PIECE);
                tokio::time::timeout(PIECE_TIMEOUT, recv.read_exact(&mut buf[..want])).await??;
                out.write_all(&buf[..want]).await?;
                left -= want as u64;
            }
            out.flush().await?;
            out.sync_all().await?;
            anyhow::Ok(())
        }
        .await;
        if result.is_err() {
            let _ = tokio::fs::remove_file(&part).await;
        }
        result
    }

    /// Makes an upload that has fully arrived the file `id`.
    pub async fn keep(&self, id: &str) -> Result<()> {
        let Some(path) = self.path(id) else {
            bail!("not a file id")
        };
        tokio::fs::rename(path.with_extension("part"), &path).await?;
        Ok(())
    }

    /// Throws away an upload that won't be kept.
    pub async fn discard(&self, id: &str) {
        if let Some(path) = self.path(id) {
            let _ = tokio::fs::remove_file(path.with_extension("part")).await;
        }
    }

    /// Deletes a kept file's bytes.
    pub async fn remove(&self, id: &str) {
        if let Some(path) = self.path(id) {
            let _ = tokio::fs::remove_file(path).await;
        }
    }

    /// Sends a whole file's bytes on the stream.
    pub async fn send(&self, id: &str, size: u64, send: &mut SendStream) -> Result<()> {
        let Some(path) = self.path(id) else {
            bail!("not a file id")
        };
        let mut file = tokio::fs::File::open(&path).await?;
        let mut left = size;
        let mut buf = vec![0u8; PIECE];
        while left > 0 {
            let want = (left as usize).min(PIECE);
            file.read_exact(&mut buf[..want]).await?;
            send.write_all(&buf[..want]).await?;
            left -= want as u64;
        }
        Ok(())
    }

    /// Whether a file's bytes are here.
    pub fn has(&self, id: &str) -> bool {
        self.path(id).is_some_and(|p| p.is_file())
    }

    /// Throws away uploads no message took in time, and the bytes of files
    /// the database no longer has (their message or channel was deleted).
    pub async fn sweep(&self, db: &Db) -> Result<usize> {
        let mut gone: HashSet<String> = db
            .drop_stray_files()
            .await
            .map_err(|e| anyhow::anyhow!("{e:?}"))?
            .into_iter()
            .collect();
        let mut entries = tokio::fs::read_dir(&self.dir).await?;
        while let Some(entry) = entries.next_entry().await? {
            let name = entry.file_name().to_string_lossy().into_owned();
            // An upload in progress has its own `.part` file: leave it.
            if name.ends_with(".part") {
                if let Ok(meta) = entry.metadata().await {
                    let old = meta
                        .modified()
                        .ok()
                        .and_then(|m| m.elapsed().ok())
                        .is_some_and(|age| age > Duration::from_secs(24 * 60 * 60));
                    if old {
                        let _ = tokio::fs::remove_file(entry.path()).await;
                    }
                }
                continue;
            }
            if !db
                .file_exists(&name)
                .await
                .map_err(|e| anyhow::anyhow!("{e:?}"))?
            {
                gone.insert(name);
            }
        }
        let mut removed = 0;
        for id in gone {
            if let Some(path) = self.path(&id) {
                if tokio::fs::remove_file(path).await.is_ok() {
                    removed += 1;
                }
            }
        }
        Ok(removed)
    }
}
