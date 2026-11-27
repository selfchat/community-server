//! Live events inside the server: one in-process broadcast that every
//! subscribed connection listens to, and who's connected right now. No
//! extra service to run.

use std::collections::HashMap;
use std::sync::Mutex;

use selfchat_proto::community::LiveEvent;
use tokio::sync::broadcast;

/// Events a slow subscriber may fall behind by before it's dropped (it
/// reconnects and catches up from the database).
const BACKLOG: usize = 4096;

pub struct Hub {
    events: broadcast::Sender<LiveEvent>,
    /// Open connections per signed-in identity.
    online: Mutex<HashMap<String, usize>>,
}

impl Default for Hub {
    fn default() -> Self {
        Self {
            events: broadcast::channel(BACKLOG).0,
            online: Mutex::new(HashMap::new()),
        }
    }
}

impl Hub {
    pub fn publish(&self, event: LiveEvent) {
        // No subscribers is fine.
        let _ = self.events.send(event);
    }

    pub fn publish_all(&self, events: impl IntoIterator<Item = LiveEvent>) {
        for event in events {
            self.publish(event);
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<LiveEvent> {
        self.events.subscribe()
    }

    /// A connection signed in. True if it's this person's first.
    pub fn arrive(&self, identity: &str) -> bool {
        let mut online = self.online.lock().expect("not poisoned");
        let n = online.entry(identity.to_string()).or_default();
        *n += 1;
        *n == 1
    }

    /// A connection closed. True if it was this person's last.
    pub fn depart(&self, identity: &str) -> bool {
        let mut online = self.online.lock().expect("not poisoned");
        match online.get_mut(identity) {
            Some(n) if *n > 1 => {
                *n -= 1;
                false
            }
            Some(_) => {
                online.remove(identity);
                true
            }
            None => false,
        }
    }

    pub fn is_online(&self, identity: &str) -> bool {
        self.online
            .lock()
            .expect("not poisoned")
            .contains_key(identity)
    }

    /// People connected right now.
    pub fn online_count(&self) -> usize {
        self.online.lock().expect("not poisoned").len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn online_while_any_device_is_connected() {
        let hub = Hub::default();
        assert!(hub.arrive("alice"));
        assert!(!hub.arrive("alice"), "a second device");
        assert!(hub.is_online("alice"));
        assert!(!hub.depart("alice"));
        assert!(hub.is_online("alice"));
        assert!(hub.depart("alice"));
        assert!(!hub.is_online("alice"));
        assert!(!hub.depart("alice"), "already gone");
        assert_eq!(hub.online_count(), 0);
    }
}
