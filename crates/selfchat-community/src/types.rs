//! The shapes communities, channels and categories build on. They gain
//! their fields with the work that stores them.

use serde::{Deserialize, Serialize};

/// A place for a group of people on a community server. One server can run
/// several.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Community {
    /// The community key, base64url. A community is its key, not this
    /// server, so its signed history can be checked and copied later.
    pub key: String,
    pub name: String,
}

/// A place to talk inside a community.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ChannelKind {
    /// A channel: text.
    Text,
    /// A voice channel.
    Voice,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Channel {
    pub id: String,
    /// The community's key.
    pub community: String,
    pub name: String,
    pub kind: ChannelKind,
    /// The category it sits in. None: above every category.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<String>,
    /// Its place in its category (or above them), from 0.
    pub position: u32,
}

/// A heading in a community's channel list that groups channels and voice
/// channels.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Category {
    pub id: String,
    /// The community's key.
    pub community: String,
    pub name: String,
    /// Its place among the community's categories, from 0.
    pub position: u32,
}
