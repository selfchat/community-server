//! Moving a community server's database from SQLite to PostgreSQL
//! (`selfchat-community migrate --to postgres`). The key and the files
//! people sent stay in the data folder: they're the same for both.

use anyhow::{bail, Context, Result};
use sqlx::any::AnyRow;
use sqlx::{AnyConnection, AssertSqlSafe, Row};

use crate::db::{Backend, Db};

/// Every table, each after the ones it refers to.
const TABLES: &[&str] = &[
    "meta",
    "owner_tokens",
    "communities",
    "members",
    "bans",
    "categories",
    "channels",
    "messages",
    "reactions",
    "invites",
    "events",
    "files",
    "profiles",
    "roles",
    "member_roles",
    "reports",
    "emoji",
    "community_pictures",
    "moderator_log",
    "device_removals",
];

/// Rows copied in one statement: PostgreSQL takes at most 65,535 values.
const ROWS_AT_ONCE: usize = 500;

struct Column {
    name: String,
    number: bool,
}

/// Copies everything in `from` (SQLite) to `to` (PostgreSQL) and returns
/// how many rows that was. All of it or none: a move that fails leaves
/// `to` as it was. `from` is never changed, and nobody can write to it
/// meanwhile. Refuses if `to` already holds a community.
pub async fn to_postgres(from: &Db, to: &Db) -> Result<u64> {
    if from.backend() != Backend::Sqlite || to.backend() != Backend::Postgres {
        bail!("only SQLite to PostgreSQL works");
    }
    // Holds the one writer's place, so nothing changes halfway through.
    let mut source = from.change().await.context(
        "couldn't lock the SQLite database. Stop the community server first, then run this again",
    )?;
    let mut target = to.change().await?;

    let known: Vec<(String,)> = sqlx::query_as(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite~_%' ESCAPE '~' AND name <> '_sqlx_migrations'",
    )
    .fetch_all(&mut *source)
    .await?;
    if let Some((table,)) = known.iter().find(|(t,)| !TABLES.contains(&t.as_str())) {
        bail!("this version doesn't know how to move the table {table}");
    }

    let (communities,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM communities")
        .fetch_one(&mut *target)
        .await?;
    if communities > 0 {
        bail!("that PostgreSQL database already holds {communities} communities. Use an empty one");
    }
    // A server started on it before moving leaves its own notes and an
    // owner link. This server's replace them.
    for table in TABLES.iter().rev() {
        sqlx::query(AssertSqlSafe(format!("DELETE FROM {table}")))
            .execute(&mut *target)
            .await?;
    }

    let mut moved = 0;
    for table in TABLES {
        let rows = copy(&mut source, &mut target, table)
            .await
            .with_context(|| format!("couldn't move the table {table}"))?;
        tracing::debug!(table, rows, "moved");
        moved += rows;
    }

    // New events go on from the highest number ever given out: apps ask for
    // the ones after the last they saw.
    let last: Option<(i64,)> =
        sqlx::query_as("SELECT seq FROM sqlite_sequence WHERE name = 'events'")
            .fetch_optional(&mut *source)
            .await?;
    if let Some((last,)) = last.filter(|(n,)| *n > 0) {
        sqlx::query("SELECT setval(pg_get_serial_sequence('events', 'id'), $1)")
            .bind(last)
            .execute(&mut *target)
            .await?;
    }
    target.commit().await?;
    source.rollback().await?;
    Ok(moved)
}

async fn copy(source: &mut AnyConnection, target: &mut AnyConnection, table: &str) -> Result<u64> {
    let columns: Vec<(String, String)> = sqlx::query_as(
        "SELECT column_name::text, data_type::text FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = $1 ORDER BY ordinal_position",
    )
    .bind(table)
    .fetch_all(&mut *target)
    .await?;
    let columns: Vec<Column> = columns
        .into_iter()
        .map(|(name, kind)| match kind.as_str() {
            "bigint" => Ok(Column { name, number: true }),
            "text" => Ok(Column {
                name,
                number: false,
            }),
            other => bail!("column {name} has an unexpected type, {other}"),
        })
        .collect::<Result<_>>()?;
    let names = columns
        .iter()
        .map(|c| c.name.as_str())
        .collect::<Vec<_>>()
        .join(", ");

    let mut moved = 0;
    let mut after = i64::MIN;
    loop {
        // By rowid, so a big table is never all in memory.
        let rows = sqlx::query(AssertSqlSafe(format!(
            "SELECT rowid AS copy_row, {names} FROM {table} WHERE rowid > $1 ORDER BY rowid LIMIT {ROWS_AT_ONCE}"
        )))
        .bind(after)
        .fetch_all(&mut *source)
        .await?;
        let Some(last) = rows.last() else {
            return Ok(moved);
        };
        after = last.try_get("copy_row")?;
        insert(target, table, &names, &columns, &rows).await?;
        moved += rows.len() as u64;
    }
}

async fn insert(
    target: &mut AnyConnection,
    table: &str,
    names: &str,
    columns: &[Column],
    rows: &[AnyRow],
) -> Result<()> {
    let values: Vec<String> = (0..rows.len())
        .map(|row| {
            let slots: Vec<String> = (1..=columns.len())
                .map(|i| format!("${}", row * columns.len() + i))
                .collect();
            format!("({})", slots.join(", "))
        })
        .collect();
    // Events keep their numbers, which PostgreSQL would rather choose itself.
    let numbers = if table == "events" {
        "OVERRIDING SYSTEM VALUE"
    } else {
        ""
    };
    let mut query = sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO {table} ({names}) {numbers} VALUES {}",
        values.join(", ")
    )));
    for row in rows {
        for c in columns {
            query = if c.number {
                query.bind(row.try_get::<Option<i64>, _>(c.name.as_str())?)
            } else {
                query.bind(row.try_get::<Option<String>, _>(c.name.as_str())?)
            };
        }
    }
    query.execute(&mut *target).await?;
    Ok(())
}
