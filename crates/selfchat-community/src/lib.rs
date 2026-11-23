//! selfchat-community: communities. Phase 5: Communities.
//!
//! A community server holds its communities and is the source of truth for them
//! until mirrors arrive in phase 5. Planned here:
//!
//! - communities, rooms, roles, members and invites
//! - accounts (one per server, Argon2id), linkable to a selfchat identity
//! - REST plus one WebSocket for messages, typing, presence and voice state,
//!   over in-process broadcast channels (no Redis)
//! - SQLite or PostgreSQL via sqlx, with full-text search to match
//! - uploads through OpenDAL, with server-made thumbnails
//! - LiveKit access tokens for voice rooms
//! - community keys and the signed history ([`selfchat_proto::event`]) from
//!   the first community, so mirrors need no migration
//!
//! The types below are the shapes the rest of the plan builds on.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RoomKind {
    Text,
    Voice,
    Announcements,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Community {
    /// The community key, base64url. A community is its key, not this server.
    pub key: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Room {
    pub id: String,
    pub community: String,
    pub name: String,
    pub kind: RoomKind,
}
