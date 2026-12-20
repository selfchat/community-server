//! Voice channels: who's in each one, and passing voice on.
//!
//! The server forwards voice itself (selfchat/mailbox-server#16): each app sends its
//! voice once, as [`VoiceSend`] datagrams (or [`AudioPacket`]s from older
//! apps) on the connection it already has to the server, and the server
//! sends each packet on to everyone else in the same voice channel as a
//! [`VoiceAudio`], tagged with the speaker's number.
//!
//! **Any number of people.** Each packet says how loud it is, so the server
//! passes on only the [`VOICES_AT_ONCE`] loudest people talking in a channel,
//! without decoding anything. Someone talking keeps their place while they
//! keep talking; a new voice takes the place of the quietest one only when
//! it's clearly louder, so voices don't flicker in and out. However many
//! people are in a channel, each listener gets at most that many voices.
//!
//! Everyone who can see a voice channel is told who's talking in it
//! ([`Voice::talking`]), in it or not.
//!
//! Nobody with their sound off is sent audio, and no voice from someone
//! whose microphone is off (by themselves or by a moderator) is passed on.
//! Nothing here is kept: a voice channel empties when the server restarts,
//! and apps join again.

use selfchat_proto::call::VideoTrack;
use selfchat_proto::community_screen::{
    ChannelKeyframe, ChannelVideo, GameAudio, Presence, Screen,
};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use iroh::endpoint::Connection;
use selfchat_proto::call::AudioPacket;
use selfchat_proto::community::limits::{TALKING_REPEAT_MS, VOICES_AT_ONCE};
use selfchat_proto::community::{
    CommunityErrorCode as Code, EventKind, LiveEvent, VoiceAudio, VoiceMember, VoiceSend, SILENT,
};

use crate::store::{now_ms, Fail, Outcome};

/// Quieter than this (decibels below full scale) isn't talking.
const TALKING: u8 = 55;
/// A speaker keeps their place this long after they last talked.
const HOLD: Duration = Duration::from_millis(500);
/// How much louder (in decibels) a new voice must be to take the quietest
/// speaker's place.
const LOUDER_BY: u8 = 6;
/// How loud a packet from an older app, which doesn't say, counts as.
const UNKNOWN_LEVEL: u8 = 30;
/// How often to look for changes in who's talking.
pub const TALKING_EVERY: Duration = Duration::from_millis(250);

/// One connection in a voice channel.
struct Seat {
    community: String,
    member: VoiceMember,
    conn: Connection,
    speaking: Speaking,
    presence: Option<(Instant, bool)>,
    /// When they last sent a [`ChannelVideo`], and whether their camera is on.
    said_video: Option<(Instant, bool)>,
    /// Cameras on their way to them, apart from shared screens.
    cameras: Arc<tokio::sync::Semaphore>,
    camera_budget: (Instant, usize),
    /// Requests for full pictures they sent this second.
    asked: (Instant, usize),
    video: Arc<tokio::sync::Semaphore>,
    budget: (Instant, usize),
    sound_budget: (Instant, usize),
}

#[derive(Default)]
struct Rooms {
    /// By connection ([`Connection::stable_id`]).
    seats: HashMap<usize, Seat>,
    /// The seats whose voices are passed on, by channel.
    speakers: HashMap<String, Vec<usize>>,
    /// Who subscribers were last told is talking, by channel, while
    /// anyone is.
    told: HashMap<String, Told>,
    /// People a moderator turned the microphone off for, by community: it
    /// stays off when they leave and join again, until a moderator turns
    /// it on.
    silenced: HashSet<(String, String)>,
    /// The next number to give someone joining.
    next: u32,
}

struct Told {
    community: String,
    /// Identities, sorted.
    talking: Vec<String>,
    at: Instant,
}

#[derive(Default)]
pub struct Voice {
    rooms: Mutex<Rooms>,
    /// The most people in any one voice channel, if this server sets one.
    max: Option<usize>,
}

fn event(community: &str, event: EventKind) -> LiveEvent {
    LiveEvent {
        id: 0,
        community: community.into(),
        at: now_ms(),
        event,
    }
}

fn left(seat: &Seat, by: Option<&str>) -> LiveEvent {
    event(
        &seat.community,
        EventKind::VoiceLeft {
            channel: seat.member.channel.clone(),
            identity: seat.member.identity.clone(),
            by: by.map(String::from),
        },
    )
}

fn talking_event(community: &str, channel: &str, talking: Vec<String>) -> LiveEvent {
    event(
        community,
        EventKind::VoiceTalking {
            channel: channel.into(),
            talking,
        },
    )
}

fn not_in_voice<T>() -> Outcome<T> {
    Err(Fail::Refused(
        Code::NotFound,
        "They aren't in a voice channel.".into(),
    ))
}

/// What joining did: your entry, everyone in the channel, and the events to
/// publish (leaving where you were, then joining).
pub struct Joined {
    pub you: VoiceMember,
    pub members: Vec<VoiceMember>,
    pub events: Vec<LiveEvent>,
}

/// Where to put someone joining a voice channel.
pub struct Joining<'a> {
    pub community: &'a str,
    pub channel: &'a str,
    pub identity: &'a str,
    pub muted: bool,
    pub sound_off: bool,
    /// The channel's limit, if it has one.
    pub limit: Option<usize>,
    /// They may join when it's full.
    pub when_full: bool,
}

impl Voice {
    /// At most `max` people in any one voice channel.
    pub fn with_max(max: usize) -> Self {
        Self {
            rooms: Mutex::default(),
            max: Some(max),
        }
    }

    /// Puts this connection in a voice channel. Whoever it signed in as
    /// leaves any other voice channel first, on any of their connections:
    /// one voice channel per person.
    pub fn join(&self, conn: &Connection, to: Joining<'_>) -> Outcome<Joined> {
        let mut rooms = self.rooms.lock().expect("not poisoned");
        let key = conn.stable_id();
        let mine: Vec<usize> = rooms
            .seats
            .iter()
            .filter(|(_, s)| s.community == to.community && s.member.identity == to.identity)
            .map(|(k, _)| *k)
            .collect();
        let others_here = rooms
            .seats
            .values()
            .filter(|s| s.member.channel == to.channel && s.member.identity != to.identity)
            .count();
        let limit = match (to.limit.filter(|_| !to.when_full), self.max) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        if let Some(limit) = limit.filter(|l| others_here >= *l) {
            return Err(Fail::Refused(
                Code::Full,
                format!("This voice channel is full: it takes {limit} people."),
            ));
        }
        let mut events = Vec::new();
        for k in mine {
            if let Some(seat) = remove(&mut rooms, k) {
                events.push(left(&seat, None));
            }
        }
        rooms.next = rooms.next.wrapping_add(1).max(1);
        let silenced = rooms
            .silenced
            .contains(&(to.community.to_string(), to.identity.to_string()));
        let you = VoiceMember {
            channel: to.channel.into(),
            identity: to.identity.into(),
            id: rooms.next,
            muted: to.muted,
            sound_off: to.sound_off,
            muted_by_moderator: silenced,
        };
        rooms.seats.insert(
            key,
            Seat {
                community: to.community.into(),
                member: you.clone(),
                conn: conn.clone(),
                speaking: Speaking::default(),
                presence: None,
                video: Arc::new(tokio::sync::Semaphore::new(4)),
                budget: (Instant::now(), 0),
                sound_budget: (Instant::now(), 0),
                said_video: None,
                cameras: Arc::new(tokio::sync::Semaphore::new(8)),
                camera_budget: (Instant::now(), 0),
                asked: (Instant::now(), 0),
            },
        );
        events.push(event(
            to.community,
            EventKind::VoiceJoined {
                member: you.clone(),
                by: None,
            },
        ));
        let members = rooms
            .seats
            .values()
            .filter(|s| s.member.channel == to.channel)
            .map(|s| s.member.clone())
            .collect();
        Ok(Joined {
            you,
            members,
            events,
        })
    }

    /// Takes this connection out of its voice channel, if it's in one.
    pub fn leave(&self, conn: &Connection) -> Option<LiveEvent> {
        let mut rooms = self.rooms.lock().expect("not poisoned");
        remove(&mut rooms, conn.stable_id()).map(|s| left(&s, None))
    }

    /// This connection's microphone or sound changed.
    pub fn update(&self, conn: &Connection, muted: bool, sound_off: bool) -> Option<LiveEvent> {
        let mut rooms = self.rooms.lock().expect("not poisoned");
        let seat = rooms.seats.get_mut(&conn.stable_id())?;
        if seat.member.muted == muted && seat.member.sound_off == sound_off {
            return None;
        }
        seat.member.muted = muted;
        seat.member.sound_off = sound_off;
        Some(event(
            &seat.community,
            EventKind::VoiceUpdated {
                member: seat.member.clone(),
                by: None,
            },
        ))
    }

    /// The voice channel someone is in, in a community.
    pub fn channel_of(&self, community: &str, identity: &str) -> Option<String> {
        let rooms = self.rooms.lock().expect("not poisoned");
        rooms
            .seats
            .values()
            .find(|s| s.community == community && s.member.identity == identity)
            .map(|s| s.member.channel.clone())
    }

    /// A moderator (`by`) turns someone's microphone off, or lets them turn
    /// it on again.
    pub fn moderate(
        &self,
        community: &str,
        identity: &str,
        muted: bool,
        by: &str,
    ) -> Outcome<Option<LiveEvent>> {
        let mut rooms = self.rooms.lock().expect("not poisoned");
        let who = (community.to_string(), identity.to_string());
        if muted {
            rooms.silenced.insert(who);
        } else {
            rooms.silenced.remove(&who);
        }
        let Some(seat) = rooms
            .seats
            .values_mut()
            .find(|s| s.community == community && s.member.identity == identity)
        else {
            return not_in_voice();
        };
        if seat.member.muted_by_moderator == muted {
            return Ok(None);
        }
        seat.member.muted_by_moderator = muted;
        Ok(Some(event(
            community,
            EventKind::VoiceUpdated {
                member: seat.member.clone(),
                by: Some(by.into()),
            },
        )))
    }

    /// A moderator (`by`) moves someone to another voice channel. They keep
    /// their number, so their app knows it's still their seat.
    pub fn move_to(
        &self,
        community: &str,
        identity: &str,
        channel: &str,
        by: &str,
    ) -> Outcome<Vec<LiveEvent>> {
        let mut rooms = self.rooms.lock().expect("not poisoned");
        let Some(key) = rooms
            .seats
            .iter()
            .find(|(_, s)| s.community == community && s.member.identity == identity)
            .map(|(k, _)| *k)
        else {
            return not_in_voice();
        };
        let from = rooms.seats[&key].member.channel.clone();
        if from == channel {
            return Ok(vec![]);
        }
        if let Some(list) = rooms.speakers.get_mut(&from) {
            list.retain(|k| *k != key);
        }
        let seat = rooms.seats.get_mut(&key).expect("found above");
        let gone = left(seat, Some(by));
        seat.presence = None;
        seat.member.channel = channel.into();
        seat.speaking = Speaking::default();
        Ok(vec![
            gone,
            event(
                community,
                EventKind::VoiceJoined {
                    member: seat.member.clone(),
                    by: Some(by.into()),
                },
            ),
        ])
    }

    /// A moderator (`by`) takes someone out of their voice channel.
    pub fn disconnect(&self, community: &str, identity: &str, by: &str) -> Outcome<LiveEvent> {
        let mut rooms = self.rooms.lock().expect("not poisoned");
        let Some(key) = rooms
            .seats
            .iter()
            .find(|(_, s)| s.community == community && s.member.identity == identity)
            .map(|(k, _)| *k)
        else {
            return not_in_voice();
        };
        let seat = remove(&mut rooms, key).expect("found above");
        Ok(left(&seat, Some(by)))
    }

    /// Who's in a community's voice channels.
    pub fn members_of(&self, community: &str) -> Vec<VoiceMember> {
        let rooms = self.rooms.lock().expect("not poisoned");
        let mut list: Vec<VoiceMember> = rooms
            .seats
            .values()
            .filter(|s| s.community == community)
            .map(|s| s.member.clone())
            .collect();
        list.sort_by_key(|m| m.id);
        list
    }

    /// Who's talking, for each voice channel where that changed since the
    /// last call, or where it's time to repeat it.
    pub fn talking(&self, now: Instant) -> Vec<LiveEvent> {
        let mut rooms = self.rooms.lock().expect("not poisoned");
        let Rooms {
            seats,
            speakers,
            told,
            ..
        } = &mut *rooms;
        let mut current: HashMap<&str, (&str, Vec<String>)> = HashMap::new();
        for (channel, keys) in speakers.iter() {
            let here = keys.iter().filter_map(|k| seats.get(k)).filter(|s| {
                s.member.channel == *channel
                    && !s.member.muted
                    && !s.member.muted_by_moderator
                    && s.speaking.lately(now)
            });
            for seat in here {
                let entry = current.entry(channel).or_insert((&seat.community, vec![]));
                entry.1.push(seat.member.identity.clone());
            }
        }
        let mut out = Vec::new();
        told.retain(|channel, t| {
            let talking = current.contains_key(channel.as_str());
            if !talking {
                out.push(talking_event(&t.community, channel, vec![]));
            }
            talking
        });
        for (channel, (community, mut talking)) in current {
            talking.sort();
            let same = told.get(channel).is_some_and(|t| {
                t.talking == talking
                    && now.duration_since(t.at) < Duration::from_millis(TALKING_REPEAT_MS)
            });
            if same {
                continue;
            }
            out.push(talking_event(community, channel, talking.clone()));
            told.insert(
                channel.into(),
                Told {
                    community: community.into(),
                    talking,
                    at: now,
                },
            );
        }
        out
    }

    /// Everyone taken out of voice by a change: a deleted voice channel
    /// empties, and someone who left or was removed from a community leaves
    /// its voice channels.
    pub fn after(&self, events: &[LiveEvent]) -> Vec<LiveEvent> {
        let mut rooms = self.rooms.lock().expect("not poisoned");
        let mut out = Vec::new();
        for e in events {
            let gone: Vec<usize> = rooms
                .seats
                .iter()
                .filter(|(_, s)| match &e.event {
                    EventKind::ChannelDeleted { channel } => &s.member.channel == channel,
                    EventKind::MemberLeft { identity } => {
                        s.community == e.community && &s.member.identity == identity
                    }
                    EventKind::CommunityDeleted => s.community == e.community,
                    _ => false,
                })
                .map(|(k, _)| *k)
                .collect();
            for k in gone {
                if let Some(seat) = remove(&mut rooms, k) {
                    out.push(left(&seat, None));
                }
            }
        }
        out
    }

    /// A datagram from this connection: someone's voice, sent on to everyone
    /// else in their voice channel who has sound on, if it's one of the
    /// loudest voices there.
    pub fn forward(&self, conn: &Connection, datagram: &[u8]) {
        if let Some(audio) = GameAudio::decode(datagram) {
            let mut rooms = self.rooms.lock().expect("not poisoned");
            let Some(sender) = rooms.seats.get_mut(&conn.stable_id()) else {
                return;
            };
            if sender.member.id != audio.seat
                || sender.member.channel != audio.channel
                || sender.member.muted_by_moderator
                || !sender
                    .presence
                    .is_some_and(|(at, live)| live && at.elapsed() < Duration::from_secs(6))
            {
                return;
            }
            // 50 packets a second, with a little room for jitter.
            if !spend(&mut sender.sound_budget, 1, 60) {
                return;
            }
            let community = sender.community.clone();
            let bytes = bytes::Bytes::copy_from_slice(datagram);
            for other in rooms.seats.values().filter(|s| {
                s.conn.stable_id() != conn.stable_id()
                    && !s.member.sound_off
                    && s.participates(&community, audio.channel)
            }) {
                let _ = other.conn.send_datagram(bytes.clone());
            }
            return;
        }
        if let Some(p) = Presence::decode(datagram) {
            let now = Instant::now();
            let mut rooms = self.rooms.lock().expect("not poisoned");
            let Some(seat) = rooms.seats.get_mut(&conn.stable_id()) else {
                return;
            };
            if seat.member.id != p.seat
                || seat.member.channel != p.channel
                || seat
                    .presence
                    .is_some_and(|(at, _)| now.duration_since(at) < Duration::from_millis(100))
            {
                return;
            }
            seat.presence = Some((now, p.screen));
            let community = seat.community.clone();
            let data = bytes::Bytes::copy_from_slice(datagram);
            for other in rooms
                .seats
                .values()
                .filter(|s| s.participates(&community, &p.channel))
            {
                let _ = other.conn.send_datagram(data.clone());
            }
            return;
        }
        // Their camera, and which video codecs they can play. They get it
        // back too, so their app knows this server passes on cameras.
        if let Some(p) = ChannelVideo::decode(datagram) {
            let now = Instant::now();
            let mut rooms = self.rooms.lock().expect("not poisoned");
            let Some(seat) = rooms.seats.get_mut(&conn.stable_id()) else {
                return;
            };
            let community = seat.community.clone();
            if seat.member.id != p.seat
                || !seat.participates(&community, p.channel)
                || seat
                    .said_video
                    .is_some_and(|(at, _)| now.duration_since(at) < Duration::from_millis(100))
            {
                return;
            }
            seat.said_video = Some((now, p.camera));
            let data = bytes::Bytes::copy_from_slice(datagram);
            for other in rooms
                .seats
                .values()
                .filter(|s| s.participates(&community, p.channel))
            {
                let _ = other.conn.send_datagram(data.clone());
            }
            return;
        }
        // Someone missed part of a video: only its sender needs to know.
        if let Some(p) = ChannelKeyframe::decode(datagram) {
            let mut rooms = self.rooms.lock().expect("not poisoned");
            let Some(seat) = rooms.seats.get_mut(&conn.stable_id()) else {
                return;
            };
            let community = seat.community.clone();
            if seat.member.id != p.seat
                || !seat.participates(&community, p.channel)
                || !spend(&mut seat.asked, 1, 30)
            {
                return;
            }
            let sender = rooms
                .seats
                .values()
                .find(|s| s.member.id == p.of && s.participates(&community, p.channel));
            if let Some(s) = sender {
                let _ = s
                    .conn
                    .send_datagram(bytes::Bytes::copy_from_slice(datagram));
            }
            return;
        }
        let (seq, level, opus) = if let Some(p) = VoiceSend::decode(datagram) {
            (p.seq, p.level, p.opus)
        } else if let Some(p) = AudioPacket::decode(datagram) {
            (p.seq, UNKNOWN_LEVEL, p.opus)
        } else {
            return;
        };
        let (from, targets): (u32, Vec<Connection>) = {
            let mut rooms = self.rooms.lock().expect("not poisoned");
            let key = conn.stable_id();
            let Some(seat) = rooms.seats.get(&key) else {
                return;
            };
            if seat.member.muted || seat.member.muted_by_moderator {
                return;
            }
            if !choose(&mut rooms, key, level, Instant::now()) {
                return;
            }
            let from = &rooms.seats[&key];
            let targets = rooms
                .seats
                .iter()
                .filter(|(k, s)| {
                    **k != key && s.member.channel == from.member.channel && !s.member.sound_off
                })
                .map(|(_, s)| s.conn.clone())
                .collect();
            (from.member.id, targets)
        };
        if targets.is_empty() {
            return;
        }
        let out = bytes::Bytes::from(VoiceAudio { from, seq, opus }.encode());
        for target in targets {
            // A full send buffer or a closing connection drops this packet
            // only; the next one comes 20 ms later.
            let _ = target.send_datagram(out.clone());
        }
    }

    /// Keep video behind voice and bound outstanding writes per viewer.
    pub fn screen(&self, conn: &Connection, bytes: Vec<u8>) {
        let Some(frame) = Screen::decode(&bytes) else {
            return;
        };
        let mut rooms = self.rooms.lock().expect("not poisoned");
        let Some(sender) = rooms.seats.get_mut(&conn.stable_id()) else {
            return;
        };
        if sender.member.id != frame.seat || sender.member.channel != frame.channel {
            return;
        }
        let camera = frame.track() == VideoTrack::Camera;
        let on = if camera {
            sender.said_video
        } else {
            sender.presence
        };
        if !on.is_some_and(|(at, live)| live && at.elapsed() < Duration::from_secs(6)) {
            return;
        }
        // At most 5 MiB per second for a screen and 2 for a camera, charging
        // tiny frames at least 32 KiB.
        let cost = bytes.len().max(32768);
        let fits = if camera {
            spend(&mut sender.camera_budget, cost, 2 * 1024 * 1024)
        } else {
            spend(&mut sender.budget, cost, 5 * 1024 * 1024)
        };
        if !fits {
            return;
        }
        let community = sender.community.clone();
        let channel = sender.member.channel.clone();
        let data = bytes::Bytes::from(bytes);
        for other in rooms.seats.values().filter(|s| {
            s.conn.stable_id() != conn.stable_id()
                && s.participates(&community, &channel)
                // Apps that never said can't show a camera.
                && (!camera || s.said_video.is_some())
        }) {
            let room = if camera { &other.cameras } else { &other.video };
            let Ok(permit) = room.clone().try_acquire_owned() else {
                continue;
            };
            let target = other.conn.clone();
            let data = data.clone();
            tokio::spawn(async move {
                let _permit = permit;
                let send = async {
                    let mut stream = target.open_uni().await.ok()?;
                    let _ = stream.set_priority(-1);
                    stream.write_all(&data).await.ok()?;
                    stream.finish().ok()
                };
                let _ = tokio::time::timeout(Duration::from_millis(500), send).await;
            });
        }
    }
}

/// Takes `cost` from a budget of `most` a second. False if it's spent.
fn spend(budget: &mut (Instant, usize), cost: usize, most: usize) -> bool {
    if budget.0.elapsed() >= Duration::from_secs(1) {
        *budget = (Instant::now(), 0);
    }
    budget.1 = budget.1.saturating_add(cost);
    budget.1 <= most
}

impl Seat {
    fn participates(&self, community: &str, channel: &str) -> bool {
        self.community == community
            && self.member.channel == channel
            && self
                .presence
                .is_some_and(|(at, _)| at.elapsed() < Duration::from_secs(6))
    }
}

/// Takes a seat out, and out of its channel's speakers.
fn remove(rooms: &mut Rooms, key: usize) -> Option<Seat> {
    let seat = rooms.seats.remove(&key)?;
    if let Some(list) = rooms.speakers.get_mut(&seat.member.channel) {
        list.retain(|k| *k != key);
        if list.is_empty() {
            rooms.speakers.remove(&seat.member.channel);
        }
    }
    Some(seat)
}

/// How loud someone's been lately, for choosing whose voices to pass on.
#[derive(Debug, Clone, Copy)]
struct Speaking {
    /// Decibels below full scale, smoothed so one loud or quiet packet
    /// doesn't decide.
    level: u8,
    /// When they last talked.
    talked_at: Option<Instant>,
}

impl Default for Speaking {
    fn default() -> Self {
        Self {
            level: SILENT,
            talked_at: None,
        }
    }
}

impl Speaking {
    /// Notes a packet this loud; whether it's talking.
    fn heard(&mut self, level: u8, now: Instant) -> bool {
        self.level = ((self.level as u16 * 3 + level as u16) / 4) as u8;
        let talking = level < TALKING;
        if talking {
            self.talked_at = Some(now);
        }
        talking
    }

    fn lately(&self, now: Instant) -> bool {
        self.talked_at.is_some_and(|t| now.duration_since(t) < HOLD)
    }
}

/// Whether a packet from `key` (talking or not) is passed on, given the
/// channel's current `speakers` and how loud each person is (`None` for
/// someone who can't be a speaker here any more).
fn pick(
    speakers: &mut Vec<usize>,
    key: usize,
    talking: bool,
    now: Instant,
    of: impl Fn(usize) -> Option<Speaking>,
) -> bool {
    speakers.retain(|k| of(*k).is_some_and(|s| s.lately(now)));
    if speakers.contains(&key) {
        return true;
    }
    let Some(mine) = of(key).filter(|_| talking) else {
        return false;
    };
    if speakers.len() < VOICES_AT_ONCE {
        speakers.push(key);
        return true;
    }
    let quietest = speakers
        .iter()
        .enumerate()
        .filter_map(|(i, k)| of(*k).map(|s| (i, s.level)))
        .max_by_key(|(_, level)| *level);
    match quietest {
        Some((i, theirs)) if theirs >= mine.level.saturating_add(LOUDER_BY) => {
            speakers[i] = key;
            true
        }
        _ => false,
    }
}

/// Notes how loud a packet from `key` is, and whether it's one of the
/// voices passed on in its channel.
fn choose(rooms: &mut Rooms, key: usize, level: u8, now: Instant) -> bool {
    let Rooms {
        seats, speakers, ..
    } = rooms;
    let Some(seat) = seats.get_mut(&key) else {
        return false;
    };
    let talking = seat.speaking.heard(level, now);
    let channel = seat.member.channel.clone();
    let list = speakers.entry(channel.clone()).or_default();
    pick(list, key, talking, now, |k| {
        seats
            .get(&k)
            .filter(|s| {
                s.member.channel == channel && !s.member.muted && !s.member.muted_by_moderator
            })
            .map(|s| s.speaking)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A channel of `n` people, numbered from 1.
    struct Room {
        people: HashMap<usize, Speaking>,
        speakers: Vec<usize>,
    }

    impl Room {
        fn new(n: usize) -> Self {
            Self {
                people: (1..=n).map(|k| (k, Speaking::default())).collect(),
                speakers: vec![],
            }
        }

        fn packet(&mut self, key: usize, level: u8, now: Instant) -> bool {
            let talking = self.people.get_mut(&key).unwrap().heard(level, now);
            let people = &self.people;
            pick(&mut self.speakers, key, talking, now, |k| {
                people.get(&k).copied()
            })
        }
    }

    fn at(start: Instant, ms: u64) -> Instant {
        start + Duration::from_millis(ms)
    }

    #[test]
    fn only_the_loudest_few_are_passed_on() {
        let start = Instant::now();
        let mut room = Room::new(50);
        let mut passed = HashSet::new();
        for step in 0..20 {
            for k in 1..=50 {
                if room.packet(k, 40, at(start, step * 20)) {
                    passed.insert(k);
                }
            }
        }
        assert_eq!(room.speakers.len(), VOICES_AT_ONCE);
        assert_eq!(
            passed.len(),
            VOICES_AT_ONCE,
            "the first few keep their places"
        );
    }

    #[test]
    fn a_much_louder_voice_takes_the_quietest_place() {
        let start = Instant::now();
        let mut room = Room::new(VOICES_AT_ONCE + 2);
        for step in 0..10 {
            for k in 1..=VOICES_AT_ONCE {
                room.packet(k, 45, at(start, step * 20));
            }
        }
        // A bit louder waits; much louder gets in.
        assert!(!room.packet(VOICES_AT_ONCE + 1, 43, at(start, 200)));
        let loud = VOICES_AT_ONCE + 2;
        let got_in = (0..10).any(|step| room.packet(loud, 15, at(start, 200 + step * 20)));
        assert!(got_in);
        assert!(room.speakers.contains(&loud));
        assert_eq!(room.speakers.len(), VOICES_AT_ONCE);
    }

    #[test]
    fn a_place_frees_up_when_someone_stops_talking() {
        let start = Instant::now();
        let mut room = Room::new(VOICES_AT_ONCE + 1);
        for k in 1..=VOICES_AT_ONCE {
            room.packet(k, 40, start);
        }
        let last = VOICES_AT_ONCE + 1;
        assert!(!room.packet(last, 40, start));
        let later = start + HOLD + Duration::from_millis(20);
        room.packet(1, 40, later);
        assert!(room.packet(last, 40, later), "the others' places ran out");
        assert!(
            !room.packet(2, SILENT, later),
            "silence never takes a place"
        );
    }

    #[test]
    fn a_speaker_who_goes_quiet_keeps_their_place_for_a_moment() {
        let start = Instant::now();
        let mut room = Room::new(2);
        assert!(room.packet(1, 30, start));
        assert!(
            room.packet(1, SILENT, at(start, 200)),
            "the end of a word still goes"
        );
        assert!(!room.packet(1, SILENT, start + HOLD + Duration::from_millis(20)));
    }
}
