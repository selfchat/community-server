//! Serving one app's connection: signing in, answering requests, and the
//! live event stream ([`selfchat_proto::community`]).

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use iroh::endpoint::{Connection, RecvStream, SendStream};
use selfchat_proto::community::{
    CommunityErrorCode as Code, CommunityRequest as Req, CommunityResponse as Res, EventKind,
    InvitePreview, LiveEvent, ServerInfo,
};
use selfchat_proto::dm::{decode_frame_body, encode_frame, frame_len};
use tokio::sync::broadcast::error::RecvError;

use crate::db::Db;
use crate::endpoint::id_string;
use crate::hub::Hub;
use crate::store::{now_ms, Fail, Outcome};

/// How long a request may take to arrive.
const READ_TIMEOUT: Duration = Duration::from_secs(30);
/// Events sent per page while catching up.
const CATCH_UP_PAGE: u32 = 500;
/// What this server can do, for [`ServerInfo::features`].
const FEATURES: &[&str] = &["communities", "invites", "live"];

/// Everything connections share.
pub struct Server {
    pub db: Arc<Db>,
    pub hub: Hub,
    limiter: Limiter,
}

impl Server {
    pub fn new(db: Arc<Db>) -> Self {
        Self {
            db,
            hub: Hub::default(),
            limiter: Limiter::default(),
        }
    }

    pub fn info() -> ServerInfo {
        ServerInfo {
            protocol: selfchat_proto::PROTOCOL_VERSION,
            version: env!("CARGO_PKG_VERSION").into(),
            features: FEATURES.iter().map(|f| f.to_string()).collect(),
        }
    }
}

/// One connection: the device iroh authenticated, and who it signed in as.
struct Session {
    device: String,
    identity: OnceLock<String>,
}

pub async fn connection(conn: Connection, server: Arc<Server>) {
    let session = Arc::new(Session {
        device: id_string(&conn.remote_id()),
        identity: OnceLock::new(),
    });
    while let Ok((send, recv)) = conn.accept_bi().await {
        let (server, session) = (server.clone(), session.clone());
        tokio::spawn(async move {
            if let Err(e) = stream(send, recv, &server, &session).await {
                tracing::debug!(error = %e, "a request stream ended early");
            }
        });
    }
    if let Some(identity) = session.identity.get() {
        if server.hub.depart(identity) {
            presence(&server, identity, false).await;
        }
    }
}

async fn read_request(recv: &mut RecvStream) -> anyhow::Result<Option<Req>> {
    let mut header = [0u8; 4];
    tokio::time::timeout(READ_TIMEOUT, recv.read_exact(&mut header)).await??;
    let mut body = vec![0u8; frame_len(header)?];
    tokio::time::timeout(READ_TIMEOUT, recv.read_exact(&mut body)).await??;
    // A request this server doesn't know is answered, not dropped.
    Ok(decode_frame_body(&body).ok())
}

async fn write<T: serde::Serialize>(send: &mut SendStream, value: &T) -> anyhow::Result<()> {
    send.write_all(&encode_frame(value)?).await?;
    Ok(())
}

async fn stream(
    mut send: SendStream,
    mut recv: RecvStream,
    server: &Server,
    session: &Session,
) -> anyhow::Result<()> {
    let response = match read_request(&mut recv).await? {
        None => error(
            Code::Unsupported,
            "This community server doesn't know that request. It may need updating.",
        ),
        Some(Req::Subscribe { after }) => return subscribe(send, after, server, session).await,
        Some(req) => match answer(req, server, session).await {
            Ok(res) => res,
            Err(Fail::Refused(code, message)) => Res::Error { message, code },
            Err(Fail::Server(e)) => {
                tracing::warn!(error = %e, "a request failed");
                error(
                    Code::Server,
                    "Something went wrong on the community server. Try again in a moment.",
                )
            }
        },
    };
    write(&mut send, &response).await?;
    send.finish()?;
    Ok(())
}

fn error(code: Code, message: &str) -> Res {
    Res::Error {
        message: message.into(),
        code,
    }
}

fn signed_in(session: &Session) -> Outcome<&str> {
    match session.identity.get() {
        Some(identity) => Ok(identity),
        None => Err(Fail::Refused(Code::SignInFirst, "Sign in first.".into())),
    }
}

fn limit(server: &Server, who: &str, action: Action) -> Outcome<()> {
    if server.limiter.allow(who, action) {
        Ok(())
    } else {
        Err(Fail::Refused(
            Code::TooMany,
            "Too many tries. Wait a minute and try again.".into(),
        ))
    }
}

async fn answer(req: Req, server: &Server, session: &Session) -> Outcome<Res> {
    let db = &server.db;
    let hub = &server.hub;
    Ok(match req {
        Req::Info => Res::Info {
            server: Server::info(),
        },
        Req::Hello { cert } => {
            if let Some(identity) = session.identity.get() {
                return Ok(Res::Welcome {
                    identity: identity.clone(),
                    server: Server::info(),
                });
            }
            limit(server, &session.device, Action::SignIn)?;
            let names_this_device =
                cert.device_id().map(|d| d.encode()) == Some(session.device.clone());
            if !names_this_device || !cert.verify() {
                return Err(Fail::Refused(
                    Code::BadCert,
                    "This device's certificate isn't valid.".into(),
                ));
            }
            let identity = cert.identity.clone();
            if session.identity.set(identity.clone()).is_ok() && hub.arrive(&identity) {
                presence(server, &identity, true).await;
            }
            Res::Welcome {
                identity,
                server: Server::info(),
            }
        }
        Req::PreviewInvite { code } => {
            let who = session
                .identity
                .get()
                .cloned()
                .unwrap_or_else(|| session.device.clone());
            limit(server, &who, Action::Invite)?;
            let community = db.preview_invite(&code).await?;
            let joined = match session.identity.get() {
                Some(identity) => db.role(&community.id, identity).await?.is_some(),
                None => false,
            };
            Res::Invite {
                preview: InvitePreview { community, joined },
            }
        }
        Req::CreateCommunity { token, key, name } => {
            let me = signed_in(session)?;
            limit(server, me, Action::Invite)?;
            let summary = db.create_community(&token, &key, &name, me).await?;
            tracing::info!(members = summary.members, "a community was created");
            Res::Community {
                community: db.snapshot(&summary.id, me, &|i| hub.is_online(i)).await?,
            }
        }
        Req::Join { code } => {
            let me = signed_in(session)?;
            limit(server, me, Action::Invite)?;
            let (community, event) = db.join(&code, me).await?;
            hub.publish_all(event);
            Res::Community {
                community: db.snapshot(&community, me, &|i| hub.is_online(i)).await?,
            }
        }
        Req::Leave { community } => {
            hub.publish(db.leave(&community, signed_in(session)?).await?);
            Res::Ok
        }
        Req::MyCommunities => Res::Communities {
            communities: db.my_communities(signed_in(session)?).await?,
        },
        Req::Community { community } => Res::Community {
            community: db
                .snapshot(&community, signed_in(session)?, &|i| hub.is_online(i))
                .await?,
        },
        Req::UpdateCommunity {
            community,
            name,
            description,
        } => {
            hub.publish(
                db.update_community(
                    &community,
                    signed_in(session)?,
                    name.as_deref(),
                    description.as_deref(),
                )
                .await?,
            );
            Res::Ok
        }
        Req::CreateChannel {
            community,
            name,
            kind,
            category,
        } => {
            let (channel, events) = db
                .create_channel(
                    &community,
                    signed_in(session)?,
                    &name,
                    kind,
                    category.as_deref(),
                )
                .await?;
            hub.publish_all(events);
            Res::Channel { channel }
        }
        Req::UpdateChannel {
            channel,
            name,
            topic,
        } => {
            let (channel, event) = db
                .update_channel(
                    &channel,
                    signed_in(session)?,
                    name.as_deref(),
                    topic.as_deref(),
                )
                .await?;
            hub.publish(event);
            Res::Channel { channel }
        }
        Req::DeleteChannel { channel } => {
            hub.publish_all(db.delete_channel(&channel, signed_in(session)?).await?);
            Res::Ok
        }
        Req::CreateCategory { community, name } => {
            let (category, events) = db
                .create_category(&community, signed_in(session)?, &name)
                .await?;
            hub.publish_all(events);
            Res::Category { category }
        }
        Req::UpdateCategory { category, name } => {
            let (category, event) = db
                .update_category(&category, signed_in(session)?, &name)
                .await?;
            hub.publish(event);
            Res::Category { category }
        }
        Req::DeleteCategory { category } => {
            hub.publish_all(db.delete_category(&category, signed_in(session)?).await?);
            Res::Ok
        }
        Req::SetLayout { community, layout } => {
            hub.publish(
                db.set_layout(&community, signed_in(session)?, &layout)
                    .await?,
            );
            Res::Ok
        }
        Req::Messages {
            channel,
            before,
            limit,
        } => {
            let (messages, more) = db
                .messages(&channel, signed_in(session)?, before.as_deref(), limit)
                .await?;
            Res::Messages { messages, more }
        }
        Req::Send {
            channel,
            text,
            nonce,
            reply_to,
        } => {
            let me = signed_in(session)?;
            limit(server, me, Action::Message)?;
            let (message, event) = db
                .send(&channel, me, &text, &nonce, reply_to.as_deref())
                .await?;
            hub.publish_all(event);
            Res::Message { message }
        }
        Req::Edit { message, text } => {
            let (message, event) = db.edit(&message, signed_in(session)?, &text).await?;
            hub.publish(event);
            Res::Message { message }
        }
        Req::Delete { message } => {
            hub.publish(db.delete_message(&message, signed_in(session)?).await?);
            Res::Ok
        }
        Req::React { message, emoji, on } => {
            let me = signed_in(session)?;
            limit(server, me, Action::Message)?;
            hub.publish_all(db.react(&message, me, &emoji, on).await?);
            Res::Ok
        }
        Req::Typing { channel } => {
            let me = signed_in(session)?;
            let (community, _) = db.channel_for(&channel, me).await?;
            hub.publish(LiveEvent {
                id: 0,
                community,
                at: now_ms(),
                event: EventKind::Typing {
                    channel,
                    by: me.to_string(),
                },
            });
            Res::Ok
        }
        Req::CreateInvite {
            community,
            max_uses,
            expires_at,
        } => {
            let me = signed_in(session)?;
            limit(server, me, Action::Invite)?;
            Res::CreatedInvite {
                invite: db
                    .create_invite(&community, me, max_uses, expires_at)
                    .await?,
            }
        }
        Req::Invites { community } => Res::Invites {
            invites: db.invites(&community, signed_in(session)?).await?,
        },
        Req::RevokeInvite { community, code } => {
            db.revoke_invite(&community, &code, signed_in(session)?)
                .await?;
            Res::Ok
        }
        Req::Remove {
            community,
            identity,
        } => {
            hub.publish_all(
                db.remove(&community, signed_in(session)?, &identity, false)
                    .await?,
            );
            Res::Ok
        }
        Req::Ban {
            community,
            identity,
        } => {
            hub.publish_all(
                db.remove(&community, signed_in(session)?, &identity, true)
                    .await?,
            );
            Res::Ok
        }
        Req::Unban {
            community,
            identity,
        } => {
            db.unban(&community, signed_in(session)?, &identity).await?;
            Res::Ok
        }
        // Handled in `stream`.
        Req::Subscribe { .. } => error(Code::Invalid, "Subscribe on its own stream."),
    })
}

/// Tells someone's communities they came online or went offline.
async fn presence(server: &Server, identity: &str, online: bool) {
    let Ok(communities) = server.db.communities_of(identity).await else {
        return;
    };
    let at = now_ms();
    for community in communities {
        server.hub.publish(LiveEvent {
            id: 0,
            community,
            at,
            event: EventKind::Presence {
                identity: identity.into(),
                online,
            },
        });
    }
}

/// Sends what was missed after `after`, then live events, for the
/// communities this person is in, until the app closes the stream.
async fn subscribe(
    mut send: SendStream,
    after: u64,
    server: &Server,
    session: &Session,
) -> anyhow::Result<()> {
    let me = match signed_in(session) {
        Ok(me) => me.to_string(),
        Err(_) => {
            write(&mut send, &error(Code::SignInFirst, "Sign in first.")).await?;
            send.finish()?;
            return Ok(());
        }
    };
    // Listen before reading the database, so nothing falls in between.
    let mut live = server.hub.subscribe();
    let mut communities: HashSet<String> = server
        .db
        .communities_of(&me)
        .await
        .map_err(fail_to_anyhow)?
        .into_iter()
        .collect();
    write(
        &mut send,
        &Res::Subscribed {
            latest: server.db.latest_event().await.map_err(fail_to_anyhow)?,
        },
    )
    .await?;

    // Catching up. Remember what was sent, so live copies aren't sent twice;
    // events can commit out of order, so a higher number isn't proof.
    let mut sent = HashSet::new();
    let mut last = after;
    loop {
        let list: Vec<String> = communities.iter().cloned().collect();
        let page = server
            .db
            .events_after(last, &list, CATCH_UP_PAGE)
            .await
            .map_err(fail_to_anyhow)?;
        for event in &page {
            write(&mut send, event).await?;
            sent.insert(event.id);
            last = event.id;
        }
        if page.len() < CATCH_UP_PAGE as usize {
            break;
        }
    }

    loop {
        let event = tokio::select! {
            event = live.recv() => event,
            _ = send.stopped() => return Ok(()),
        };
        let event = match event {
            Ok(event) => event,
            // Too far behind: close, and the app subscribes again from where it got to.
            Err(RecvError::Lagged(_)) => break,
            Err(RecvError::Closed) => break,
        };
        if event.id != 0 && (event.id <= after || sent.remove(&event.id)) {
            continue;
        }
        let mine = |identity: &str| identity == me;
        if let EventKind::MemberJoined { member } = &event.event {
            if mine(&member.identity) {
                communities.insert(event.community.clone());
            }
        }
        if !communities.contains(&event.community) {
            continue;
        }
        write(&mut send, &event).await?;
        if let EventKind::MemberLeft { identity } = &event.event {
            if mine(identity) {
                communities.remove(&event.community);
            }
        }
    }
    send.finish()?;
    Ok(())
}

fn fail_to_anyhow(fail: Fail) -> anyhow::Error {
    match fail {
        Fail::Server(e) => e,
        Fail::Refused(_, message) => anyhow::anyhow!(message),
    }
}

// Rate limits ------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Action {
    /// Signing in, per device.
    SignIn,
    /// Previewing and joining invites, making invites and communities.
    Invite,
    /// Messages and reactions.
    Message,
}

impl Action {
    /// How many per minute.
    fn per_minute(self) -> u32 {
        match self {
            Action::SignIn => 20,
            Action::Invite => 30,
            Action::Message => 120,
        }
    }
}

/// A fixed one-minute window per person (or device) and action.
#[derive(Default)]
struct Limiter {
    windows: Mutex<HashMap<(String, Action), (Instant, u32)>>,
}

impl Limiter {
    fn allow(&self, who: &str, action: Action) -> bool {
        let mut windows = self.windows.lock().expect("not poisoned");
        let now = Instant::now();
        if windows.len() > 100_000 {
            windows.retain(|_, (start, _)| now.duration_since(*start) < Duration::from_secs(60));
        }
        let (start, count) = windows.entry((who.to_string(), action)).or_insert((now, 0));
        if now.duration_since(*start) >= Duration::from_secs(60) {
            *start = now;
            *count = 0;
        }
        *count += 1;
        *count <= action.per_minute()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_limiter_counts_per_person_and_action() {
        let limiter = Limiter::default();
        for _ in 0..Action::SignIn.per_minute() {
            assert!(limiter.allow("bob", Action::SignIn));
        }
        assert!(!limiter.allow("bob", Action::SignIn));
        assert!(limiter.allow("carol", Action::SignIn), "someone else");
        assert!(limiter.allow("bob", Action::Message), "another action");
    }
}
