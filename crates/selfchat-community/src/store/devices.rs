//! Signed device removals, shared by all of a person's communities.

use std::collections::HashMap;

use selfchat_proto::device_removal::{DeviceRemoval, MAX_DEVICE_REMOVALS};

use super::{refuse, Code, Db, Outcome};

/// One per device, newest first. Break ties consistently so resending
/// the same removals in a different order changes nothing.
fn newest(removals: impl Iterator<Item = DeviceRemoval>) -> Vec<DeviceRemoval> {
    let mut devices = HashMap::<String, DeviceRemoval>::new();
    for removal in removals {
        if devices
            .get(&removal.device)
            .is_none_or(|old| removal.at > old.at)
        {
            devices.insert(removal.device.clone(), removal);
        }
    }
    let mut kept: Vec<_> = devices.into_values().collect();
    kept.sort_unstable_by(|a, b| b.at.cmp(&a.at).then(a.device.cmp(&b.device)));
    kept.truncate(MAX_DEVICE_REMOVALS);
    kept
}

impl Db {
    pub(crate) async fn device_removals(&self, identity: &str) -> Outcome<Vec<DeviceRemoval>> {
        let row: Option<(String,)> =
            sqlx::query_as("SELECT removals FROM device_removals WHERE identity = $1")
                .bind(identity)
                .fetch_optional(self.pool())
                .await?;
        match row {
            Some((json,)) => Ok(serde_json::from_str(&json)?),
            None => Ok(vec![]),
        }
    }

    /// Called under the server's sign-in lock after checking signatures.
    /// Only members can add a row, and a repeat needs no write.
    pub(crate) async fn keep_device_removals(
        &self,
        identity: &str,
        removals: &[DeviceRemoval],
    ) -> Outcome<bool> {
        let old = self.device_removals(identity).await?;
        let kept = newest(old.iter().chain(removals).cloned());
        if old == kept {
            return Ok(false);
        }
        let change = sqlx::query(
            "INSERT INTO device_removals (identity, removals)
             SELECT $1, $2 WHERE EXISTS (SELECT 1 FROM members WHERE identity = $1)
             ON CONFLICT (identity) DO UPDATE SET removals = excluded.removals",
        )
        .bind(identity)
        .bind(serde_json::to_string(&kept)?)
        .execute(self.pool())
        .await?;
        if change.rows_affected() == 0 {
            return refuse(Code::NotAllowed, "Join a community on this server first.");
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_newest_removal_of_each_device_counts() {
        let removal = |n: usize, at| DeviceRemoval {
            identity: "alice".into(),
            device: n.to_string(),
            at,
            signature: String::new(),
        };
        let entries = (0..=MAX_DEVICE_REMOVALS).map(|n| removal(n, n as i64));
        let kept = newest(entries.chain([removal(0, 1000), removal(0, 0)]));
        assert_eq!(kept.len(), MAX_DEVICE_REMOVALS);
        assert_eq!(kept[0], removal(0, 1000));
        assert_eq!(kept.last(), Some(&removal(2, 2)));
        assert_eq!(newest(kept.iter().cloned().rev()), kept);
    }
}
