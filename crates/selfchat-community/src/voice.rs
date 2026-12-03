//! Voice channels: who's in each one, and passing voice on.
//!
//! The server forwards voice itself (selfchat/mailbox-server#16): each app sends its
//! voice once, as [`AudioPacket`] datagrams on the connection it already
//! has to the server, and the server sends each packet on to everyone else
//! in the same voice channel as a [`VoiceAudio`], tagged with the speaker's
//! number. Nobody with their sound off is sent anything, and nothing from
//! someone whose microphone is off is passed on. Nothing here is kept: a
//! voice channel empties when the server restarts, and apps join again.

use std::collections::HashMap;
use std::sync::Mutex;

use iroh::endpoint::Connection;
use selfchat_proto::call::AudioPacket;
use selfchat_proto::community::{
    CommunityErrorCode as Code, EventKind, LiveEvent, VoiceAudio, VoiceMember,
};

use crate::store::{now_ms, Fail, Outcome};

/// One connection in a voice channel.
struct Seat {
    community: String,
    member: VoiceMember,
    conn: Connection,
}

#[derive(Default)]
struct Rooms {
    /// By connection ([`Connection::stable_id`]).
    seats: HashMap<usize, Seat>,
    /// The next number to give someone joining.
    next: u32,
}

pub struct Voice {
    rooms: Mutex<Rooms>,
    /// The most people in one voice channel.
    max: usize,
}

impl Default for Voice {
    fn default() -> Self {
        Self::new(selfchat_proto::community::limits::VOICE_CHANNEL)
    }
}

fn event(community: &str, event: EventKind) -> LiveEvent {
    LiveEvent {
        id: 0,
        community: community.into(),
        at: now_ms(),
        event,
    }
}

fn left(seat: &Seat) -> LiveEvent {
    event(
        &seat.community,
        EventKind::VoiceLeft {
            channel: seat.member.channel.clone(),
            identity: seat.member.identity.clone(),
        },
    )
}

/// What joining did: your entry, everyone in the channel, and the events to
/// publish (leaving where you were, then joining).
pub struct Joined {
    pub you: VoiceMember,
    pub members: Vec<VoiceMember>,
    pub events: Vec<LiveEvent>,
}

impl Voice {
    pub fn new(max: usize) -> Self {
        Self {
            rooms: Mutex::new(Rooms::default()),
            max,
        }
    }

    /// Puts this connection in a voice channel. Whoever it signed in as
    /// leaves any other voice channel first, on any of their connections:
    /// one voice channel per person.
    pub fn join(
        &self,
        conn: &Connection,
        community: &str,
        channel: &str,
        identity: &str,
        muted: bool,
        sound_off: bool,
    ) -> Outcome<Joined> {
        let mut rooms = self.rooms.lock().expect("not poisoned");
        let key = conn.stable_id();
        let mine: Vec<usize> = rooms
            .seats
            .iter()
            .filter(|(_, s)| s.member.identity == identity)
            .map(|(k, _)| *k)
            .collect();
        let others_here = rooms
            .seats
            .values()
            .filter(|s| s.member.channel == channel && s.member.identity != identity)
            .count();
        if others_here >= self.max {
            return Err(Fail::Refused(
                Code::Full,
                format!("This voice channel is full: it takes {} people.", self.max),
            ));
        }
        let mut events = Vec::new();
        for k in mine {
            if let Some(seat) = rooms.seats.remove(&k) {
                events.push(left(&seat));
            }
        }
        rooms.next = rooms.next.wrapping_add(1).max(1);
        let you = VoiceMember {
            channel: channel.into(),
            identity: identity.into(),
            id: rooms.next,
            muted,
            sound_off,
        };
        rooms.seats.insert(
            key,
            Seat {
                community: community.into(),
                member: you.clone(),
                conn: conn.clone(),
            },
        );
        events.push(event(
            community,
            EventKind::VoiceJoined {
                member: you.clone(),
            },
        ));
        let members = rooms
            .seats
            .values()
            .filter(|s| s.member.channel == channel)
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
        rooms.seats.remove(&conn.stable_id()).map(|s| left(&s))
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
            },
        ))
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
                    _ => false,
                })
                .map(|(k, _)| *k)
                .collect();
            for k in gone {
                if let Some(seat) = rooms.seats.remove(&k) {
                    out.push(left(&seat));
                }
            }
        }
        out
    }

    /// A datagram from this connection: someone's voice, sent on to everyone
    /// else in their voice channel who has sound on.
    pub fn forward(&self, conn: &Connection, datagram: &[u8]) {
        let Some(packet) = AudioPacket::decode(datagram) else {
            return;
        };
        let (from, targets): (u32, Vec<Connection>) = {
            let rooms = self.rooms.lock().expect("not poisoned");
            let Some(from) = rooms.seats.get(&conn.stable_id()) else {
                return;
            };
            if from.member.muted {
                return;
            }
            let targets = rooms
                .seats
                .iter()
                .filter(|(k, s)| {
                    **k != conn.stable_id()
                        && s.member.channel == from.member.channel
                        && !s.member.sound_off
                })
                .map(|(_, s)| s.conn.clone())
                .collect();
            (from.member.id, targets)
        };
        if targets.is_empty() {
            return;
        }
        let out = bytes::Bytes::from(VoiceAudio::forward(from, &packet));
        for target in targets {
            // A full send buffer or a closing connection drops this packet
            // only; the next one comes 20 ms later.
            let _ = target.send_datagram(out.clone());
        }
    }
}
