//! The community server over iroh.
//!
//! The server is reached by its key (see [`crate::key`]): it publishes its
//! relay address to the Mainline DHT, and the app connects to it directly
//! when it can, through a relay when it can't, encrypted either way. So a
//! server behind a home router needs no domain, certificate or open port.
//!
//! It answers on [`ALPN`]. The requests and live events the app and the
//! server exchange arrive with live updates; until then a connection is
//! accepted and closed with [`NOT_READY`].

use std::sync::Arc;
use std::time::Duration;

use iroh::endpoint::presets;
use iroh::{Endpoint, EndpointAddr, EndpointId, RelayMode, SecretKey};
use iroh_mainline_address_lookup::DhtAddressLookup;
use iroh_mdns_address_lookup::MdnsAddressLookup;
use selfchat_proto::identity::IdentityId;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use crate::db::{meta, Db};

/// The connection protocol between the app and a community server. Moves
/// to selfchat-proto with the requests and events it carries.
pub const ALPN: &[u8] = b"selfchat/community/1";

/// Close code: this server doesn't serve requests yet.
pub const NOT_READY: u32 = 1;

/// Connections served at once; more are refused rather than queued.
const MAX_CONNECTIONS: usize = 1024;
/// How long a connection may take to finish its handshake.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(20);

#[derive(Debug, Clone)]
pub struct EndpointConfig {
    /// Use iroh's public relays when a direct path fails.
    pub relays: bool,
    /// Publish the server's address to the Mainline DHT, so apps find it by key.
    pub dht: bool,
    /// Be found by apps on the same network.
    pub mdns: bool,
    /// Listen only on localhost (tests).
    pub localhost_only: bool,
}

impl Default for EndpointConfig {
    fn default() -> Self {
        Self {
            relays: true,
            dht: true,
            mdns: true,
            localhost_only: false,
        }
    }
}

/// An iroh endpoint id as the base64url id the protocol uses.
pub fn id_string(id: &EndpointId) -> String {
    IdentityId(*id.as_bytes()).encode()
}

pub struct CommunityEndpoint {
    endpoint: Endpoint,
    tasks: Vec<JoinHandle<()>>,
}

impl CommunityEndpoint {
    pub async fn start(key: SecretKey, db: Arc<Db>, cfg: EndpointConfig) -> anyhow::Result<Self> {
        let mut builder = Endpoint::builder(presets::Minimal)
            .secret_key(key)
            .alpns(vec![ALPN.to_vec()])
            .relay_mode(if cfg.relays {
                iroh::endpoint::default_relay_mode()
            } else {
                RelayMode::Disabled
            });
        if cfg.localhost_only {
            builder = builder.clear_ip_transports().bind_addr("127.0.0.1:0")?;
        }
        if cfg.dht {
            builder = builder.address_lookup(DhtAddressLookup::builder());
        }
        if cfg.mdns {
            builder = builder.address_lookup(MdnsAddressLookup::builder().service_name("selfchat"));
        }
        let endpoint = builder.bind().await?;
        let id = id_string(&endpoint.id());
        db.set_meta(meta::SERVER_ID, &id).await?;
        tracing::info!(server_id = %id, "community server reachable over iroh");

        let mut tasks = vec![tokio::spawn(accept_loop(endpoint.clone()))];
        // Keep the current relay in meta, so owner links (and later invite
        // links) name it and the app's first connection is quick.
        if cfg.relays {
            let ep = endpoint.clone();
            tasks.push(tokio::spawn(async move {
                loop {
                    let _ = tokio::time::timeout(Duration::from_secs(15), ep.online()).await;
                    if let Some(url) = ep.addr().relay_urls().next() {
                        if let Err(e) = db.set_meta(meta::RELAY, &url.to_string()).await {
                            tracing::warn!(error = %e, "couldn't note the server's relay");
                        }
                    }
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }
            }));
        }
        Ok(Self { endpoint, tasks })
    }

    pub fn id(&self) -> EndpointId {
        self.endpoint.id()
    }

    pub fn addr(&self) -> EndpointAddr {
        self.endpoint.addr()
    }

    /// Waits until the server is reachable through a relay, at most `wait`.
    pub async fn online(&self, wait: Duration) -> bool {
        tokio::time::timeout(wait, self.endpoint.online())
            .await
            .is_ok()
    }

    pub async fn shutdown(self) {
        for task in &self.tasks {
            task.abort();
        }
        self.endpoint.close().await;
    }
}

async fn accept_loop(endpoint: Endpoint) {
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    while let Some(incoming) = endpoint.accept().await {
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            incoming.refuse();
            continue;
        };
        tokio::spawn(async move {
            let _slot = slot;
            let conn = match tokio::time::timeout(HANDSHAKE_TIMEOUT, incoming).await {
                Ok(Ok(conn)) => conn,
                Ok(Err(e)) => return tracing::debug!(error = %e, "incoming connection failed"),
                Err(_) => return,
            };
            conn.close(
                NOT_READY.into(),
                b"this community server doesn't serve requests yet",
            );
        });
    }
}
