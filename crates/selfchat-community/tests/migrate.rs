//! Moving a community server from SQLite to PostgreSQL. Runs when
//! `SELFCHAT_TEST_POSTGRES_URL` is set, in a new database of its own.

use std::time::Duration;

use selfchat_community::db::{Backend, Db};
use selfchat_community::migrate::to_postgres;
use selfchat_proto::community::PictureKind;
use selfchat_proto::dm::ShownStatus;
use selfchat_proto::identity::DeviceKey;

async fn fresh_postgres(admin: &str) -> String {
    use sqlx::Executor;
    sqlx::any::install_default_drivers();
    let name = format!(
        "community_test_{}",
        selfchat_community::store::new_id()
            .to_lowercase()
            .replace(['-', '_'], "")
    );
    let pool = sqlx::AnyPool::connect(admin).await.unwrap();
    pool.execute(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .await
        .unwrap();
    pool.close().await;
    let (base, _) = admin.rsplit_once('/').unwrap();
    format!("{base}/{name}")
}

async fn community(db: &Db) -> String {
    let token = db.new_owner_token(Duration::from_secs(60)).await.unwrap();
    let key = DeviceKey::generate().public().encode();
    db.create_community(&token, &key, "Book club", "alice")
        .await
        .unwrap()
        .id
}

#[tokio::test]
async fn everything_moves_to_postgres_once() {
    let Ok(admin) = std::env::var("SELFCHAT_TEST_POSTGRES_URL") else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let old = Db::open(None, dir.path()).await.unwrap();
    old.set_meta("relay", "https://relay.example.org./")
        .await
        .unwrap();
    let id = community(&old).await;
    let code = old
        .create_invite(&id, "alice", Some(5), None)
        .await
        .unwrap()
        .code;
    old.join(&code, "bob", ShownStatus::ONLINE).await.unwrap();
    old.set_profile("bob", "Bob Smith", None, ShownStatus::ONLINE)
        .await
        .unwrap();
    let state = old
        .snapshot(&id, "alice", &|_| ShownStatus::OFFLINE)
        .await
        .unwrap();
    let general = state.channels[0].id.clone();
    // More than fit in one statement, with text a careless copy would break.
    let mut last = String::new();
    for i in 0..620 {
        let text = format!("It's note {i}: ünï 🎉 $1 \\ \"x\"");
        let (message, _) = old
            .send(&general, "bob", &text, &format!("n{i}"), None, &[], &[])
            .await
            .unwrap();
        last = message.id;
    }
    let url = "https://example.org";
    old.edit(&last, "bob", url).await.unwrap();
    old.set_embed(
        &last,
        "bob",
        selfchat_proto::dm::Embed {
            url: url.into(),
            title: Some("A book".into()),
            description: None,
            site: None,
            image: Some("data:image/png;base64,aGk=".into()),
            is_image: false,
            video: None,
        },
    )
    .await
    .unwrap();
    old.react(&last, "alice", "🎉", true).await.unwrap();
    old.pin(&last, "alice", true).await.unwrap();
    old.remove(&id, "alice", "mallory", true).await.unwrap();
    old.set_picture(&id, "alice", PictureKind::Banner, "f1", "image/png", 3)
        .await
        .unwrap();

    let url = fresh_postgres(&admin).await;
    let new = Db::open(Some(&url), dir.path()).await.unwrap();
    assert_eq!(new.backend(), Backend::Postgres);
    // The new database was started on first, so it has notes of its own.
    new.set_meta("relay", "another").await.unwrap();
    new.new_owner_token(Duration::from_secs(60)).await.unwrap();

    assert!(to_postgres(&old, &new).await.unwrap() > 620);

    assert_eq!(
        new.meta("relay").await.unwrap(),
        old.meta("relay").await.unwrap()
    );
    assert_eq!(new.owner_tokens_waiting().await.unwrap(), 0);
    assert_eq!(new.counts().await.unwrap(), (1, 2));
    assert_eq!(
        json(
            &new.snapshot(&id, "alice", &|_| ShownStatus::OFFLINE)
                .await
                .unwrap()
        ),
        json(
            &old.snapshot(&id, "alice", &|_| ShownStatus::OFFLINE)
                .await
                .unwrap()
        )
    );
    assert_eq!(
        json(&new.messages(&general, "bob", None, 100).await.unwrap().0),
        json(&old.messages(&general, "bob", None, 100).await.unwrap().0)
    );
    let bans = new.bans(&id, "alice").await.unwrap();
    assert_eq!(bans[0].by.as_deref(), Some("alice"));
    assert_eq!(bans, old.bans(&id, "alice").await.unwrap());
    let (log, _) = new.moderator_log(&id, "alice", None, 10).await.unwrap();
    assert_eq!(log.len(), 1);
    assert_eq!(
        log,
        old.moderator_log(&id, "alice", None, 10).await.unwrap().0
    );
    let all = [id.clone()];
    assert_eq!(
        json(&new.events_after(0, &all, 10_000).await.unwrap()),
        json(&old.events_after(0, &all, 10_000).await.unwrap())
    );

    // It goes on from there: the next event has the next number, and the
    // invite still works.
    let before = new.latest_event().await.unwrap();
    assert_eq!(before, old.latest_event().await.unwrap());
    new.join(&code, "carol", ShownStatus::ONLINE).await.unwrap();
    assert_eq!(new.latest_event().await.unwrap(), before + 1);

    // Moving again would undo what happened since.
    let again = to_postgres(&old, &new).await.unwrap_err();
    assert!(again.to_string().contains("already holds"), "{again}");
    assert_eq!(new.counts().await.unwrap(), (1, 3));
    // The old database is as it was, and can be written to again.
    old.join(&code, "dave", ShownStatus::ONLINE).await.unwrap();
}

fn json(v: &impl serde::Serialize) -> serde_json::Value {
    serde_json::to_value(v).unwrap()
}
