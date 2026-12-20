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
//! - communities, channels, categories, messages, members and invites, and
//!   every change as a numbered event ([`store`])
//! - signing in with a selfchat identity, answering requests and the live
//!   event stream ([`serve`]), over one in-process broadcast ([`hub`])
//! - owner links ([`selfchat_proto::community::OwnerLink`]) that make
//!   someone the owner of a new community
//! - voice channels: who's in each, and passing everyone's voice on to the
//!   others ([`voice`])
//! - files in messages, kept in the data folder ([`files`])
//!
//! The protocol is [`selfchat_proto::community`]. Still to come
//! (selfchat/client#177 has the whole plan): roles beyond owner, moderator
//! and member, and signed history ([`selfchat_proto::event`]).

pub mod access;
pub mod db;
pub mod endpoint;
pub mod files;
pub mod hub;
pub mod key;
pub mod migrate;
pub mod serve;
pub mod store;
pub mod voice;

/// Seconds since the epoch.
pub fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}
