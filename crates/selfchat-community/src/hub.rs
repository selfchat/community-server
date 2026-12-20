//! Live events inside the server: one in-process broadcast that every
//! subscribed connection listens to, and who's connected right now. No
//! extra service to run.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use selfchat_proto::community::{LiveEvent, Playing};
use selfchat_proto::community_screen::GameActivity;
use tokio::sync::broadcast;

/// Events a slow subscriber may fall behind by before it's dropped (it
/// reconnects and catches up from the database).
const BACKLOG: usize = 4096;

/// How long an event waits for one numbered before it that hasn't come: it
/// may never, if its change failed as it was saved.
const WAIT_FOR_EARLIER: Duration = Duration::from_millis(100);

pub struct Hub {
    line: Arc<Line>,
    /// Open connections per signed-in identity.
    online: Mutex<HashMap<String, usize>>,
    /// The games people are playing, oldest first. Never stored.
    games: Mutex<Vec<Game>>,
}

/// Sends numbered events on in the order of their numbers. Changes made at
/// the same moment can finish saving in one order and get here in another;
/// an app that heard of 6 and was cut off before 5 would never ask for 5.
struct Line {
    events: broadcast::Sender<LiveEvent>,
    order: Mutex<Order>,
}

#[derive(Default)]
struct Order {
    /// The number expected next; `None` until the server says where events
    /// are up to, and until then they go straight on.
    next: Option<u64>,
    /// Events waiting for an earlier one.
    waiting: BTreeMap<u64, LiveEvent>,
}

impl Line {
    fn send(&self, event: LiveEvent) {
        // No subscribers is fine.
        let _ = self.events.send(event);
    }

    fn publish(self: &Arc<Self>, event: LiveEvent) {
        // Number 0: passing news, like typing, that isn't kept.
        if event.id == 0 {
            return self.send(event);
        }
        let mut order = self.order.lock().expect("not poisoned");
        let Some(next) = order.next else {
            return self.send(event);
        };
        if event.id > next {
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                let (line, id) = (self.clone(), event.id);
                order.waiting.insert(id, event);
                runtime.spawn(async move {
                    tokio::time::sleep(WAIT_FOR_EARLIER).await;
                    line.stop_waiting(id);
                });
                return;
            }
        }
        order.next = Some(next.max(event.id + 1));
        self.send(event);
        self.send_ready(&mut order);
    }

    /// Sends on every event whose turn it is.
    fn send_ready(&self, order: &mut Order) {
        while let Some(event) = order.next.and_then(|next| order.waiting.remove(&next)) {
            order.next = Some(event.id + 1);
            self.send(event);
        }
    }

    /// Event `id` has waited long enough: it and those before it go on.
    fn stop_waiting(&self, id: u64) {
        let mut order = self.order.lock().expect("not poisoned");
        while let Some(first) = order.waiting.first_entry().filter(|e| *e.key() <= id) {
            let event = first.remove();
            order.next = Some(event.id + 1);
            self.send(event);
        }
        self.send_ready(&mut order);
    }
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
            line: Arc::new(Line {
                events: broadcast::channel(BACKLOG).0,
                order: Mutex::default(),
            }),
            online: Mutex::new(HashMap::new()),
            games: Mutex::new(Vec::new()),
        }
    }
}

impl Hub {
    /// Events are numbered up to `latest` so far: from now on they're sent
    /// in the order of their numbers.
    pub fn start_after(&self, latest: u64) {
        self.line.order.lock().expect("not poisoned").next = Some(latest + 1);
    }

    pub fn publish(&self, event: LiveEvent) {
        self.line.publish(event);
    }

    pub fn publish_all(&self, events: impl IntoIterator<Item = LiveEvent>) {
        for event in events {
            self.publish(event);
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<LiveEvent> {
        self.line.events.subscribe()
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

    /// A community was deleted.
    pub fn community_gone(&self, community: &str) {
        self.games
            .lock()
            .expect("not poisoned")
            .retain(|g| g.community != community);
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

    fn numbered(id: u64) -> LiveEvent {
        LiveEvent {
            id,
            community: "books".into(),
            at: 1,
            event: selfchat_proto::community::EventKind::Unknown,
        }
    }

    #[tokio::test]
    async fn events_are_sent_in_the_order_of_their_numbers() {
        let hub = Hub::default();
        hub.start_after(4);
        let mut heard = hub.subscribe();
        // 6 and 7 finished saving after 5, but got here first.
        for id in [7, 6, 0, 5, 8] {
            hub.publish(numbered(id));
        }
        let mut ids = vec![];
        for _ in 0..5 {
            ids.push(heard.recv().await.unwrap().id);
        }
        assert_eq!(ids, [0, 5, 6, 7, 8], "passing news (0) doesn't wait");
    }

    #[tokio::test]
    async fn an_event_that_never_comes_holds_the_others_up_only_briefly() {
        let hub = Hub::default();
        hub.start_after(4);
        let mut heard = hub.subscribe();
        hub.publish(numbered(7));
        hub.publish(numbered(6));
        for id in [6, 7] {
            let event = tokio::time::timeout(Duration::from_secs(5), heard.recv()).await;
            assert_eq!(event.unwrap().unwrap().id, id);
        }
        // If it does come after all, it's still sent on.
        hub.publish(numbered(5));
        hub.publish(numbered(8));
        assert_eq!(heard.recv().await.unwrap().id, 5);
        assert_eq!(heard.recv().await.unwrap().id, 8);
    }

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
