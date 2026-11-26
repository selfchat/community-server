//! selfchat-community: the community server.
//!
//! A community server runs communities: their channels, voice channels and
//! categories, members, roles and invites. Anyone can run one, with Docker
//! or without. Everything a community has is stored on its server, so channel
//! messages aren't end-to-end encrypted: whoever runs the server can read
//! them, and the app says so. Direct chats and groups never come here.
//!
//! The app connects straight to the server over iroh, by the server's key
//! ([`key`], [`endpoint`]), so a server needs no domain, certificate or open
//! port. People sign in with their selfchat identity: no accounts or
//! passwords.
//!
//! What's here so far:
//!
//! - the server's key, kept in its data folder ([`key`])
//! - storage in SQLite, or PostgreSQL for large communities ([`db`])
//! - the iroh endpoint the app reaches it on ([`endpoint`])
//! - the owner link that makes someone the owner of the first community
//!   ([`owner_link`])
//! - the shapes communities, channels and categories build on ([`Community`],
//!   [`Channel`], [`Category`])
//!
//! Still to come (selfchat/client#177 has the whole plan): communities and
//! channels, signing in and invites, roles, live updates, signed history
//! ([`selfchat_proto::event`]), uploads and voice channels.

pub mod db;
pub mod endpoint;
pub mod key;
pub mod owner_link;
mod types;

pub use types::{Category, Channel, ChannelKind, Community};

/// Seconds since the epoch.
pub fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}
