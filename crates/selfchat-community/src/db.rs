//! Where a community server keeps everything: SQLite by default, one file
//! in the data folder with nothing else to run; PostgreSQL for large
//! communities (`SELFCHAT_DATABASE_URL=postgres://…`).
//!
//! Both go through one pool with the same queries. Each has its own
//! migrations folder (`migrations/sqlite`, `migrations/postgres`), so a step
//! can use what its database does best. A migration, once released, is
//! never edited: add a new one.

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use rand::RngCore;
use sqlx::any::{install_default_drivers, AnyPoolOptions};
use sqlx::migrate::Migrator;
use sqlx::{Any, AnyPool, Executor, Transaction};

use crate::now;

static SQLITE: Migrator = sqlx::migrate!("./migrations/sqlite");
static POSTGRES: Migrator = sqlx::migrate!("./migrations/postgres");

/// The SQLite file's name in the data folder.
pub const SQLITE_FILE: &str = "community.db";

/// What the server keeps in `meta`.
pub mod meta {
    /// The server's iroh id, base64url, for `status`.
    pub const SERVER_ID: &str = "server_id";
    /// The relay the server was last reachable through, for owner links.
    pub const RELAY: &str = "relay";
    /// Set once the first owner link was printed in the logs.
    pub const FIRST_OWNER_LINK: &str = "first_owner_link";
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backend {
    Sqlite,
    Postgres,
}

impl std::fmt::Display for Backend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Backend::Sqlite => "SQLite",
            Backend::Postgres => "PostgreSQL",
        })
    }
}

pub struct Db {
    pool: AnyPool,
    backend: Backend,
    /// The SQLite file, if that's what this is.
    sqlite_file: Option<PathBuf>,
}

impl Db {
    /// Opens the database and brings it up to date: PostgreSQL at `url` if
    /// given, otherwise SQLite in the data folder.
    pub async fn open(url: Option<&str>, data_dir: &Path) -> Result<Self> {
        install_default_drivers();
        let (url, backend, sqlite_file) = match url.map(str::trim).filter(|u| !u.is_empty()) {
            Some(u) if u.starts_with("postgres://") || u.starts_with("postgresql://") => (u.to_string(), Backend::Postgres, None),
            Some(_) => bail!("SELFCHAT_DATABASE_URL must be a PostgreSQL address (postgres://…). Leave it out to use SQLite in the data folder."),
            None => {
                std::fs::create_dir_all(data_dir).with_context(|| format!("couldn't make the data folder {}", data_dir.display()))?;
                let file = data_dir.join(SQLITE_FILE);
                // `sqlite://D:\data\…` reads D as a host: a Windows path needs
                // forward slashes and a third slash before the drive.
                let path = file.display().to_string().replace('\\', "/");
                let path = if path.starts_with('/') { path } else { format!("/{path}") };
                (format!("sqlite://{path}?mode=rwc"), Backend::Sqlite, Some(file))
            }
        };
        let mut options = AnyPoolOptions::new()
            .max_connections(if backend == Backend::Sqlite { 4 } else { 16 })
            .acquire_timeout(Duration::from_secs(30));
        if backend == Backend::Sqlite {
            // Readers don't wait for the writer, and a busy file waits a
            // moment instead of failing (`status` runs beside the server).
            options = options.after_connect(|conn, _| {
                Box::pin(async move {
                    conn.execute("PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 5000; PRAGMA foreign_keys = ON;").await?;
                    Ok(())
                })
            });
        }
        let pool = options.connect(&url).await.with_context(|| match backend {
            Backend::Sqlite => format!(
                "couldn't open {}",
                sqlite_file.as_deref().unwrap_or(Path::new("")).display()
            ),
            Backend::Postgres => {
                "couldn't reach the PostgreSQL database in SELFCHAT_DATABASE_URL".into()
            }
        })?;
        match backend {
            Backend::Sqlite => SQLITE.run(&pool).await,
            Backend::Postgres => POSTGRES.run(&pool).await,
        }
        .context("couldn't bring the database up to date")?;
        Ok(Self {
            pool,
            backend,
            sqlite_file,
        })
    }

    pub(crate) fn pool(&self) -> &AnyPool {
        &self.pool
    }

    /// Starts a change: a transaction that writes. In SQLite it takes the
    /// one writer's place from the start, so changes at the same moment
    /// wait for each other. One that read first and only then wrote would
    /// be refused straight away ("database is locked"), without waiting.
    pub(crate) async fn change(&self) -> sqlx::Result<Transaction<'static, Any>> {
        match self.backend {
            Backend::Sqlite => self.pool.begin_with("BEGIN IMMEDIATE").await,
            Backend::Postgres => self.pool.begin().await,
        }
    }

    pub fn backend(&self) -> Backend {
        self.backend
    }

    pub fn sqlite_file(&self) -> Option<&Path> {
        self.sqlite_file.as_deref()
    }

    /// How much space the database takes, in bytes.
    pub async fn size(&self) -> Result<u64> {
        Ok(match (&self.backend, &self.sqlite_file) {
            (Backend::Sqlite, Some(file)) => ["", "-wal", "-shm"]
                .iter()
                .filter_map(|end| std::fs::metadata(format!("{}{end}", file.display())).ok())
                .map(|m| m.len())
                .sum(),
            _ => {
                let (size,): (i64,) = sqlx::query_as("SELECT pg_database_size(current_database())")
                    .fetch_one(&self.pool)
                    .await?;
                size.max(0) as u64
            }
        })
    }

    pub async fn meta(&self, key: &str) -> Result<Option<String>> {
        let row: Option<(String,)> = sqlx::query_as("SELECT value FROM meta WHERE key = $1")
            .bind(key)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.map(|(v,)| v))
    }

    pub async fn set_meta(&self, key: &str, value: &str) -> Result<()> {
        sqlx::query("INSERT INTO meta (key, value) VALUES ($1, $2) ON CONFLICT (key) DO UPDATE SET value = excluded.value")
            .bind(key)
            .bind(value)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Makes a one-time owner token that works for `valid_for`. Only its
    /// hash is kept, so the database alone can't be used to take a
    /// community.
    pub async fn new_owner_token(&self, valid_for: Duration) -> Result<String> {
        let mut bytes = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut bytes);
        let token = B64.encode(bytes);
        let created = now();
        sqlx::query(
            "INSERT INTO owner_tokens (token_hash, created_at, expires_at) VALUES ($1, $2, $3)",
        )
        .bind(token_hash(&token))
        .bind(created)
        .bind(created + valid_for.as_secs() as i64)
        .execute(&self.pool)
        .await?;
        Ok(token)
    }

    /// Uses up an owner token. True if it was valid: not used, not expired.
    /// One statement, so two people opening the same link can't both win.
    pub async fn take_owner_token(&self, token: &str) -> Result<bool> {
        let now = now();
        let done = sqlx::query("UPDATE owner_tokens SET used_at = $1 WHERE token_hash = $2 AND used_at IS NULL AND expires_at > $1")
            .bind(now)
            .bind(token_hash(token))
            .execute(&self.pool)
            .await?;
        Ok(done.rows_affected() == 1)
    }

    /// Owner links that still work: not used and not expired.
    pub async fn owner_tokens_waiting(&self) -> Result<i64> {
        let (n,): (i64,) = sqlx::query_as(
            "SELECT COUNT(*) FROM owner_tokens WHERE used_at IS NULL AND expires_at > $1",
        )
        .bind(now())
        .fetch_one(&self.pool)
        .await?;
        Ok(n)
    }

    pub async fn close(&self) {
        self.pool.close().await;
    }
}

pub(crate) fn token_hash(token: &str) -> String {
    blake3::hash(token.as_bytes()).to_hex().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn db() -> (tempfile::TempDir, Db) {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(None, dir.path()).await.unwrap();
        (dir, db)
    }

    #[tokio::test]
    async fn sqlite_by_default_in_the_data_folder() {
        let (dir, db) = db().await;
        assert_eq!(db.backend(), Backend::Sqlite);
        assert!(dir.path().join(SQLITE_FILE).exists());
        assert!(db.size().await.unwrap() > 0);
    }

    #[tokio::test]
    async fn opening_again_keeps_everything() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(None, dir.path()).await.unwrap();
        db.set_meta(meta::RELAY, "https://relay.example.org./")
            .await
            .unwrap();
        db.close().await;
        let db = Db::open(Some("  "), dir.path()).await.unwrap();
        assert_eq!(
            db.meta(meta::RELAY).await.unwrap().as_deref(),
            Some("https://relay.example.org./")
        );
    }

    #[tokio::test]
    async fn only_postgres_addresses() {
        let dir = tempfile::tempdir().unwrap();
        assert!(Db::open(Some("mysql://localhost/selfchat"), dir.path())
            .await
            .is_err());
    }

    #[tokio::test]
    async fn meta_is_replaced() {
        let (_dir, db) = db().await;
        assert_eq!(db.meta(meta::RELAY).await.unwrap(), None);
        db.set_meta(meta::RELAY, "a").await.unwrap();
        db.set_meta(meta::RELAY, "b").await.unwrap();
        assert_eq!(db.meta(meta::RELAY).await.unwrap().as_deref(), Some("b"));
    }

    #[tokio::test]
    async fn an_owner_token_works_once() {
        let (_dir, db) = db().await;
        let token = db.new_owner_token(Duration::from_secs(60)).await.unwrap();
        assert_eq!(db.owner_tokens_waiting().await.unwrap(), 1);
        assert!(!db.take_owner_token("someone else's").await.unwrap());
        assert!(db.take_owner_token(&token).await.unwrap());
        assert!(!db.take_owner_token(&token).await.unwrap());
        assert_eq!(db.owner_tokens_waiting().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn an_expired_owner_token_doesnt_work() {
        let (_dir, db) = db().await;
        let token = db.new_owner_token(Duration::ZERO).await.unwrap();
        assert_eq!(db.owner_tokens_waiting().await.unwrap(), 0);
        assert!(!db.take_owner_token(&token).await.unwrap());
    }

    #[tokio::test]
    async fn only_the_hash_is_kept() {
        let (_dir, db) = db().await;
        let token = db.new_owner_token(Duration::from_secs(60)).await.unwrap();
        let (kept,): (String,) = sqlx::query_as("SELECT token_hash FROM owner_tokens")
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert_ne!(kept, token);
        assert_eq!(kept, token_hash(&token));
    }

    /// Every server that's already running gets the whole schema when it's
    /// updated, from any older version, and keeps what it holds.
    async fn upgrades_from_every_version(all: &Migrator, admin: Option<&str>) {
        let steps: Vec<_> = all.iter().cloned().collect();
        // 1 is before communities: there's nothing to keep yet.
        for version in 2..=steps.len() {
            let dir = tempfile::tempdir().unwrap();
            install_default_drivers();
            let url = match admin {
                Some(admin) => {
                    let name = format!(
                        "upgrade_test_{}",
                        crate::store::new_id()
                            .to_lowercase()
                            .replace(['-', '_'], "")
                    );
                    let pool = AnyPool::connect(admin).await.unwrap();
                    pool.execute(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
                        .await
                        .unwrap();
                    pool.close().await;
                    format!("{}/{name}", admin.rsplit_once('/').unwrap().0)
                }
                None => {
                    let file = dir.path().join(SQLITE_FILE).display().to_string();
                    let path = file.replace('\\', "/");
                    format!("sqlite:///{}?mode=rwc", path.trim_start_matches('/'))
                }
            };

            // A server from back then, with a community in use.
            let old = AnyPoolOptions::new()
                .max_connections(1)
                .connect(&url)
                .await
                .unwrap();
            Migrator::with_migrations(steps[..version].to_vec())
                .run(&old)
                .await
                .unwrap();
            for sql in [
                "INSERT INTO communities (id, name, owner, created_at) VALUES ('c', 'Book club', 'alice', 1)",
                "INSERT INTO members (community, identity, role, joined_at) VALUES ('c', 'alice', 'owner', 1)",
                "INSERT INTO channels (id, community, name, kind, position) VALUES ('general', 'c', 'general', 'text', 0)",
                "INSERT INTO messages (id, channel, author, text, nonce, sent_at) VALUES ('m', 'general', 'alice', 'See https://example.com', 'n', 1)",
                "INSERT INTO events (community, at, body) VALUES ('c', 1, '{}')",
            ] {
                old.execute(sql).await.unwrap();
            }
            old.close().await;

            // Started again with this version: it reads and writes as a new one does.
            let db = Db::open(admin.map(|_| url.as_str()), dir.path())
                .await
                .unwrap_or_else(|e| panic!("upgrading from version {version}: {e:#}"));
            let (done,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM _sqlx_migrations")
                .fetch_one(&db.pool)
                .await
                .unwrap();
            assert_eq!(done as usize, steps.len(), "from version {version}");
            assert_eq!(db.communities_of("alice").await.unwrap(), ["c"]);
            let embed = serde_json::from_value(
                serde_json::json!({ "url": "https://example.com", "title": "A page" }),
            )
            .unwrap();
            db.set_embed("m", "alice", embed).await.unwrap();
            let (kept, _) = db.messages("general", "alice", None, 10).await.unwrap();
            assert_eq!(kept.len(), 1, "from version {version}");
            assert_eq!(kept[0].text, "See https://example.com");
            assert!(kept[0].embed.is_some(), "from version {version}");
            assert!(db.device_removals("alice").await.unwrap().is_empty());
            assert_eq!(
                db.events_after(0, &["c".into()], 10).await.unwrap().len(),
                2
            );
            db.close().await;
        }
    }

    #[tokio::test]
    async fn every_old_version_upgrades_and_keeps_everything() {
        upgrades_from_every_version(&SQLITE, None).await;
    }

    /// With `SELFCHAT_TEST_POSTGRES_URL`, in new databases of its own.
    #[tokio::test]
    async fn every_old_version_upgrades_on_postgres_too() {
        if let Ok(admin) = std::env::var("SELFCHAT_TEST_POSTGRES_URL") {
            upgrades_from_every_version(&POSTGRES, Some(&admin)).await;
        }
    }

    /// The two databases take the same steps, so neither is left behind.
    #[test]
    fn both_databases_have_the_same_steps() {
        let names = |m: &Migrator| -> Vec<_> {
            m.iter()
                .map(|s| (s.version, s.description.clone()))
                .collect()
        };
        assert_eq!(names(&SQLITE), names(&POSTGRES));
    }

    /// Runs the same checks against PostgreSQL when
    /// `SELFCHAT_TEST_POSTGRES_URL` points at an empty database.
    #[tokio::test]
    async fn postgres_when_given() {
        let Ok(url) = std::env::var("SELFCHAT_TEST_POSTGRES_URL") else {
            return;
        };
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(Some(&url), dir.path()).await.unwrap();
        assert_eq!(db.backend(), Backend::Postgres);
        assert!(!dir.path().join(SQLITE_FILE).exists());
        db.set_meta(meta::RELAY, "a").await.unwrap();
        db.set_meta(meta::RELAY, "b").await.unwrap();
        assert_eq!(db.meta(meta::RELAY).await.unwrap().as_deref(), Some("b"));
        let token = db.new_owner_token(Duration::from_secs(60)).await.unwrap();
        assert!(db.take_owner_token(&token).await.unwrap());
        assert!(!db.take_owner_token(&token).await.unwrap());
        assert!(db.size().await.unwrap() > 0);
    }
}
