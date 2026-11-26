//! The community server answers on its ALPN, by its key.

use std::sync::Arc;
use std::time::Duration;

use iroh::endpoint::{presets, ConnectionError};
use iroh::{Endpoint, RelayMode, SecretKey};
use selfchat_community::db::{meta, Db};
use selfchat_community::endpoint::{id_string, CommunityEndpoint, EndpointConfig, ALPN, NOT_READY};
use selfchat_community::key;

fn local() -> EndpointConfig {
    EndpointConfig {
        relays: false,
        dht: false,
        mdns: false,
        localhost_only: true,
    }
}

#[tokio::test]
async fn reachable_by_its_key() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Db::open(None, dir.path()).await.unwrap());
    let server_key = key::load_or_make(dir.path()).unwrap();
    let server = CommunityEndpoint::start(server_key.clone(), db.clone(), local())
        .await
        .unwrap();
    assert_eq!(server.id(), server_key.public());
    assert_eq!(
        db.meta(meta::SERVER_ID).await.unwrap(),
        Some(id_string(&server.id()))
    );

    let app = Endpoint::builder(presets::Minimal)
        .secret_key(SecretKey::from_bytes(&[3; 32]))
        .relay_mode(RelayMode::Disabled)
        .clear_ip_transports()
        .bind_addr("127.0.0.1:0")
        .unwrap()
        .bind()
        .await
        .unwrap();
    let conn = tokio::time::timeout(Duration::from_secs(10), app.connect(server.addr(), ALPN))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(conn.remote_id(), server.id());
    // No requests yet: the server says so and closes.
    match tokio::time::timeout(Duration::from_secs(10), conn.closed())
        .await
        .unwrap()
    {
        ConnectionError::ApplicationClosed(close) => assert_eq!(close.error_code, NOT_READY.into()),
        other => panic!("closed with {other:?}"),
    }
    app.close().await;
    server.shutdown().await;
}

#[tokio::test]
async fn other_protocols_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Db::open(None, dir.path()).await.unwrap());
    let server = CommunityEndpoint::start(key::load_or_make(dir.path()).unwrap(), db, local())
        .await
        .unwrap();
    let app = Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .clear_ip_transports()
        .bind_addr("127.0.0.1:0")
        .unwrap()
        .bind()
        .await
        .unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        app.connect(server.addr(), b"selfchat/node/1"),
    )
    .await
    .unwrap();
    assert!(result.is_err());
    app.close().await;
    server.shutdown().await;
}
