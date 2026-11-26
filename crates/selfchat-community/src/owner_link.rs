//! The owner link: what `selfchat-community owner-link` shows (and the
//! server prints in its logs on first start) to paste into the app.
//! Whoever opens it first creates a community on this server and becomes
//! its owner. It works once, for a limited time.
//!
//! `selfchat://community-owner/<base64url JSON>`, like the pairing link.
//! This moves to selfchat-proto before the app reads it, with signing in.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use selfchat_proto::identity::IdentityId;
use serde::{Deserialize, Serialize};

pub const SCHEME_PREFIX: &str = "selfchat://community-owner/";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnerLink {
    pub v: u8,
    /// The community server's iroh id, base64url.
    pub server: String,
    /// A relay where the server was reachable. Hint only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay: Option<String>,
    /// The one-time owner token, base64url.
    pub token: String,
}

#[derive(Debug, thiserror::Error)]
#[error("this isn't an owner link")]
pub struct InvalidOwnerLink;

impl OwnerLink {
    pub fn encode(&self) -> String {
        format!(
            "{SCHEME_PREFIX}{}",
            B64.encode(serde_json::to_vec(self).expect("serializes"))
        )
    }

    pub fn decode(input: &str) -> Result<Self, InvalidOwnerLink> {
        let payload = input
            .trim()
            .strip_prefix(SCHEME_PREFIX)
            .ok_or(InvalidOwnerLink)?;
        let json = B64.decode(payload).map_err(|_| InvalidOwnerLink)?;
        let link: Self = serde_json::from_slice(&json).map_err(|_| InvalidOwnerLink)?;
        if link.v != 1 || link.token.is_empty() || IdentityId::decode(&link.server).is_none() {
            return Err(InvalidOwnerLink);
        }
        Ok(link)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn server() -> String {
        IdentityId(*iroh::SecretKey::from_bytes(&[7; 32]).public().as_bytes()).encode()
    }

    #[test]
    fn round_trip() {
        let link = OwnerLink {
            v: 1,
            server: server(),
            relay: Some("https://relay.example.org./".into()),
            token: "abc".into(),
        };
        let text = link.encode();
        assert!(text.starts_with(SCHEME_PREFIX));
        assert_eq!(OwnerLink::decode(&format!("  {text}\n")).unwrap(), link);
    }

    #[test]
    fn rejects_other_links() {
        assert!(OwnerLink::decode("selfchat://pair/e30").is_err());
        assert!(OwnerLink::decode(&format!("{SCHEME_PREFIX}not base64!")).is_err());
        let bad = |link: OwnerLink| OwnerLink::decode(&link.encode()).is_err();
        assert!(bad(OwnerLink {
            v: 2,
            server: server(),
            relay: None,
            token: "abc".into()
        }));
        assert!(bad(OwnerLink {
            v: 1,
            server: "nope".into(),
            relay: None,
            token: "abc".into()
        }));
        assert!(bad(OwnerLink {
            v: 1,
            server: server(),
            relay: None,
            token: String::new()
        }));
    }
}
