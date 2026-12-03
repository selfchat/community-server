//! The community server over iroh.
//!
//! The server is reached by its key (see [`crate::key`]): it publishes its
//! relay address to the Mainline DHT, and the app connects to it directly
//! when it can, through a relay when it can't, encrypted either way. So a
//! server behind a home router needs no domain, certificate or open port.
//!
//! It listens on a fixed UDP port ([`DEFAULT_PORT`]) so that, where the
//! port is open, apps connect straight to it instead of through a relay:
//! quicker, and better for voice channels. Links carry the relay, and the
//! app remembers the addresses it reached the server at, so the DHT is only
//! needed to find a server whose address changed while the app was away.
//! Many hosts block the DHT's traffic: the server checks at start and
//! leaves it out there. If the port is taken it listens on a free one.
//!
//! It answers on [`ALPN`] ([`selfchat_proto::community`]); [`crate::serve`]
//! serves each connection.

use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use iroh::endpoint::{presets, BindOpts};
use iroh::{Endpoint, EndpointAddr, EndpointId, RelayMode, SecretKey};
use iroh_mainline_address_lookup::DhtAddressLookup;
use iroh_mdns_address_lookup::MdnsAddressLookup;
use selfchat_proto::identity::IdentityId;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use crate::db::meta;
use crate::serve::{self, Server};

pub use selfchat_proto::community::ALPN;

/// Connections served at once; more are refused rather than queued.
const MAX_CONNECTIONS: usize = 1024;
/// How long a connection may take to finish its handshake.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(20);
/// The UDP port the server listens on, unless told otherwise.
pub const DEFAULT_PORT: u16 = 7481;

#[derive(Debug, Clone)]
pub struct EndpointConfig {
    /// Use iroh's public relays when a direct path fails.
    pub relays: bool,
    /// Publish the server's address to the Mainline DHT, so apps find it by
    /// key (only where this machine can reach the DHT).
    pub dht: bool,
    /// Be found by apps on the same network.
    pub mdns: bool,
    /// Listen only on localhost (tests).
    pub localhost_only: bool,
    /// The UDP port to listen on, for IPv4 and IPv6; 0 picks a free one, as
    /// does a port another program is using.
    pub port: u16,
}

impl Default for EndpointConfig {
    fn default() -> Self {
        Self {
            relays: true,
            dht: true,
            mdns: true,
            localhost_only: false,
            port: DEFAULT_PORT,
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
    pub async fn start(
        key: SecretKey,
        server: Arc<Server>,
        cfg: EndpointConfig,
    ) -> anyhow::Result<Self> {
        // The DHT only where this machine can reach it: many hosts block
        // its traffic, and iroh would then complain every two seconds.
        let dht = cfg.dht && dht_reachable().await;
        if cfg.dht && !dht {
            tracing::info!(
                "this machine can't reach the Mainline DHT (its host may block that traffic), so the server isn't published there. That's fine: apps connect through the server's links and the addresses they last reached it at"
            );
        }
        let builder = || {
            let mut builder = Endpoint::builder(presets::Minimal)
                .secret_key(key.clone())
                .alpns(vec![ALPN.to_vec()])
                .relay_mode(if cfg.relays {
                    iroh::endpoint::default_relay_mode()
                } else {
                    RelayMode::Disabled
                });
            if dht {
                builder = builder.address_lookup(DhtAddressLookup::builder());
            }
            if cfg.mdns {
                builder =
                    builder.address_lookup(MdnsAddressLookup::builder().service_name("selfchat"));
            }
            builder
        };
        let endpoint = if cfg.localhost_only {
            builder()
                .clear_ip_transports()
                .bind_addr("127.0.0.1:0")?
                .bind()
                .await?
        } else {
            match bind_on(builder(), cfg.port).await {
                Ok(endpoint) => endpoint,
                // Port taken (another program, or a second server on this
                // machine): any free port still works, through a relay
                // where the firewall doesn't let it in.
                Err(e) if cfg.port != 0 => {
                    tracing::warn!(error = %e, port = cfg.port, "UDP port in use, listening on another one; apps may connect through a relay instead of directly");
                    bind_on(builder(), 0).await?
                }
                Err(e) => return Err(e),
            }
        };
        let id = id_string(&endpoint.id());
        let db = server.db.clone();
        db.set_meta(meta::SERVER_ID, &id).await?;
        let port = endpoint
            .bound_sockets()
            .first()
            .map(|a| a.port())
            .unwrap_or(cfg.port);
        tracing::info!(server_id = %id, udp_port = port, "community server reachable over iroh");

        let mut tasks = vec![tokio::spawn(accept_loop(endpoint.clone(), server))];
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

async fn accept_loop(endpoint: Endpoint, server: Arc<Server>) {
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    while let Some(incoming) = endpoint.accept().await {
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            incoming.refuse();
            continue;
        };
        let server = server.clone();
        tokio::spawn(async move {
            let _slot = slot;
            let conn = match tokio::time::timeout(HANDSHAKE_TIMEOUT, incoming).await {
                Ok(Ok(conn)) => conn,
                Ok(Err(e)) => return tracing::debug!(error = %e, "incoming connection failed"),
                Err(_) => return,
            };
            serve::connection(conn, server).await;
        });
    }
}

/// Whether this machine can reach the Mainline DHT: one ping to its
/// bootstrap nodes, all at once, waiting a few seconds for any answer.
async fn dht_reachable() -> bool {
    const BOOTSTRAP: [&str; 3] = [
        "dht.transmissionbt.com:6881",
        "dht.libtorrent.org:25401",
        "router.bittorrent.com:6881",
    ];
    // A DHT "ping" (KRPC, bencoded).
    const PING: &[u8] = b"d1:ad2:id20:selfchat-community-0e1:q4:ping1:t2:sc1:y1:qe";
    let Ok(socket) = tokio::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).await else {
        return false;
    };
    let mut sent = false;
    for host in BOOTSTRAP {
        sent |= socket.send_to(PING, host).await.is_ok();
    }
    let mut buf = [0u8; 512];
    sent && matches!(
        tokio::time::timeout(Duration::from_secs(5), socket.recv_from(&mut buf)).await,
        Ok(Ok(_))
    )
}

/// Binds the endpoint on `port`, for IPv4 and, where there is one, IPv6
/// (Docker's default network has none).
async fn bind_on(builder: iroh::endpoint::Builder, port: u16) -> anyhow::Result<Endpoint> {
    Ok(builder
        .clear_ip_transports()
        .bind_addr(SocketAddr::from((Ipv4Addr::UNSPECIFIED, port)))?
        .bind_addr_with_opts(
            SocketAddr::from((Ipv6Addr::UNSPECIFIED, port)),
            BindOpts::default().set_is_required(false),
        )?
        .bind()
        .await?)
}
