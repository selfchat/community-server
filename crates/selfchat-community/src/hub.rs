//! Live events inside the server: one in-process broadcast that every
//! subscribed connection listens to, and who's connected right now. No
//! extra service to run.

use std::collections::HashMap;
use std::sync::Mutex;

use selfchat_proto::community::{LiveEvent, Playing};
use selfchat_proto::community_screen::GameActivity;
use tokio::sync::broadcast;

/// Events a slow subscriber may fall behind by before it's dropped (it
/// reconnects and catches up from the database).
const BACKLOG: usize = 4096;

pub struct Hub {
    events: broadcast::Sender<LiveEvent>,
    /// Open connections per signed-in identity.
    online: Mutex<HashMap<String, usize>>,
    /// The games people are playing, oldest first. Never stored.
    games: Mutex<Vec<Game>>,
}

/// A game one device said its person is playing, in one community.
struct Game {
    /// Its connection, so the game goes when that closes.
    conn: usize,
    community: String,
    identity: String,
    game: GameActivity,
}

/// What someone plays in a community now; `None` once they stopped.
pub type Change = (String, String, Option<GameActivity>);

impl Default for Hub {
    fn default() -> Self {
        Self {
            events: broadcast::channel(BACKLOG).0,
            online: Mutex::new(HashMap::new()),
            games: Mutex::new(Vec::new()),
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

    /// A device says what its person is playing in a community, or that they
    /// stopped. Returns the change, if what others see is different now.
    pub fn set_game(
        &self,
        conn: usize,
        community: &str,
        identity: &str,
        game: Option<GameActivity>,
    ) -> Option<Change> {
        let mut games = self.games.lock().expect("not poisoned");
        let before = shown(&games, community, identity);
        games.retain(|g| g.conn != conn || g.community != community || g.identity != identity);
        if let Some(game) = game {
            games.push(Game {
                conn,
                community: community.into(),
                identity: identity.into(),
                game,
            });
        }
        let now = shown(&games, community, identity);
        (now != before).then(|| (community.into(), identity.into(), now))
    }

    /// A connection closed: the games it told of go with it, unless another
    /// device of theirs is playing.
    pub fn forget_games(&self, conn: usize) -> Vec<Change> {
        let mine: Vec<(String, String)> = {
            let games = self.games.lock().expect("not poisoned");
            games
                .iter()
                .filter(|g| g.conn == conn)
                .map(|g| (g.community.clone(), g.identity.clone()))
                .collect()
        };
        mine.iter()
            .filter_map(|(c, i)| self.set_game(conn, c, i, None))
            .collect()
    }

    /// Someone is no longer in a community.
    pub fn member_gone(&self, community: &str, identity: &str) {
        self.games
            .lock()
            .expect("not poisoned")
            .retain(|g| g.community != community || g.identity != identity);
    }

    /// Who's playing what in a community.
    pub fn playing(&self, community: &str) -> Vec<Playing> {
        let games = self.games.lock().expect("not poisoned");
        let mut out: Vec<Playing> = Vec::new();
        // The newest of each person's devices.
        for g in games.iter().rev().filter(|g| g.community == community) {
            if !out.iter().any(|p| p.identity == g.identity) {
                out.push(Playing {
                    identity: g.identity.clone(),
                    game: g.game.clone(),
                });
            }
        }
        out
    }

    /// People connected right now.
    pub fn online_count(&self) -> usize {
        self.online.lock().expect("not poisoned").len()
    }
}

fn shown(games: &[Game], community: &str, identity: &str) -> Option<GameActivity> {
    games
        .iter()
        .rev()
        .find(|g| g.community == community && g.identity == identity)
        .map(|g| g.game.clone())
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

    #[test]
    fn a_game_lasts_as_long_as_the_connection_that_told_of_it() {
        let game = |title: &str| GameActivity {
            title: title.into(),
            details: String::new(),
            join: String::new(),
            started: 1,
        };
        let hub = Hub::default();
        let change = hub.set_game(1, "books", "alice", Some(game("Chess")));
        assert_eq!(change.unwrap().2, Some(game("Chess")));
        assert!(
            hub.set_game(1, "books", "alice", Some(game("Chess")))
                .is_none(),
            "nothing new to tell"
        );
        hub.set_game(2, "books", "alice", Some(game("Go")));
        assert_eq!(hub.playing("books").len(), 1, "one game per person");
        assert_eq!(hub.playing("books")[0].game, game("Go"), "the newest");
        assert!(hub.playing("films").is_empty());
        // The second device goes: the first one's game shows again.
        assert_eq!(
            hub.forget_games(2),
            vec![("books".into(), "alice".into(), Some(game("Chess")))]
        );
        assert_eq!(
            hub.forget_games(1),
            vec![("books".into(), "alice".into(), None)]
        );
        assert!(hub.playing("books").is_empty());
        hub.set_game(3, "books", "alice", Some(game("Chess")));
        hub.member_gone("books", "alice");
        assert!(hub.playing("books").is_empty());
    }
}
