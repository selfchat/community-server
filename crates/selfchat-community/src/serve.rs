//! Serving one app's connection: signing in, answering requests, and the
//! live event stream ([`selfchat_proto::community`]).

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use iroh::endpoint::{Connection, RecvStream, SendStream};
use selfchat_proto::community::{
    CommunityErrorCode as Code, CommunityRequest as Req, CommunityResponse as Res, EventKind,
    InvitePreview, LiveEvent, Permission, PictureKind, ServerInfo,
};
use selfchat_proto::device_removal::{DeviceRemoval, MAX_DEVICE_REMOVALS};
use selfchat_proto::dm::{decode_frame_body, encode_frame, frame_len, PresenceState};
use selfchat_proto::identity::DeviceCert;
use tokio::sync::broadcast::error::RecvError;

use crate::db::Db;
use crate::endpoint::id_string;
use crate::files::Files;
use crate::hub::Hub;
use crate::store::{now_ms, Fail, Outcome};
use crate::voice::{Joining, Voice, TALKING_EVERY};

/// How long a request may take to arrive.
const READ_TIMEOUT: Duration = Duration::from_secs(30);
/// Events sent per page while catching up.
const CATCH_UP_PAGE: u32 = 32; // Events can carry a 200 KiB picture each.
/// What this server can do, for [`ServerInfo::features`].
const FEATURES: &[&str] = &[
    "communities",
    "invites",
    "live",
    "voice",
    "files",
    "pins",
    "mentions",
    "profiles",
    "roles",
    "reports",
    "search",
    "emoji",
    "games",
    "roleColors",
    "serverVersion",
    "pictures",
    "bans",
    "moderatorLog",
    "deleteCommunity",
    "linkPreviews",
    "deviceRemovals",
    "statuses",
];

/// Everything connections share.
pub struct Server {
    pub db: Arc<Db>,
    pub hub: Hub,
    pub voice: Voice,
    /// Files in messages.
    pub files: Files,
    limiter: Limiter,
    /// Sign-ins may run together. A removal waits until every sign-in
    /// that read the old list has registered its connection.
    sign_ins: tokio::sync::RwLock<()>,
    devices: Mutex<HashMap<usize, (DeviceCert, Connection)>>,
}

impl Server {
    pub fn new(db: Arc<Db>, files: Files) -> Self {
        Self {
            db,
            files,
            hub: Hub::default(),
            voice: Voice::default(),
            limiter: Limiter::default(),
            sign_ins: Default::default(),
            devices: Default::default(),
        }
    }

    /// At most `max` people in any one voice channel (otherwise only a
    /// channel's own limit counts).
    pub fn with_voice_limit(mut self, max: usize) -> Self {
        self.voice = Voice::with_max(max);
        self
    }

    async fn remove_devices(&self, me: &str, removals: Vec<DeviceRemoval>) -> Outcome<()> {
        if removals.len() > MAX_DEVICE_REMOVALS || removals.iter().any(|r| r.identity != me) {
            return Err(Fail::Refused(
                Code::Invalid,
                format!(
                    "Only send your own device removals, up to {MAX_DEVICE_REMOVALS} at a time."
                ),
            ));
        }
        if removals.is_empty() {
            return Ok(());
        }
        // Apps resend the same signed notes on every sign-in. The exact
        // notes already kept passed verify when stored. Check them again
        // if the clock might have moved behind their timestamps.
        let known = self.db.device_removals(me).await?;
        let now = now_ms();
        if removals.iter().all(|r| r.at <= now && known.contains(r)) {
            return Ok(());
        }
        // A full list can take a while to check. Keep voice and other
        // sign-ins moving, and change nothing unless every signature holds.
        let removals = tokio::task::spawn_blocking(move || {
            let now = now_ms();
            if removals.iter().all(|r| r.verify(now)) {
                Ok(removals)
            } else {
                Err(Fail::Refused(
                    Code::Invalid,
                    "A device removal isn't valid.".into(),
                ))
            }
        })
        .await??;
        let _exclusive = self.sign_ins.write().await;
        if self.db.keep_device_removals(me, &removals).await? {
            let devices = self.devices.lock().expect("not poisoned");
            for (cert, conn) in devices.values() {
                if cert.identity == me && removals.iter().any(|r| r.refuses(cert)) {
                    conn.close(0u32.into(), b"device removed");
                    self.hub.publish_all(self.voice.leave(conn));
                }
            }
        }
        Ok(())
    }

    /// Publishes events, and whoever they take out of voice.
    fn publish(&self, events: Vec<LiveEvent>) {
        let gone = self.voice.after(&events);
        for e in &events {
            match &e.event {
                EventKind::MemberLeft { identity } => {
                    self.hub.member_gone(&e.community, identity);
                }
                EventKind::CommunityDeleted => self.hub.community_gone(&e.community),
                _ => {}
            }
        }
        self.hub.publish_all(events);
        self.hub.publish_all(gone);
    }

    /// Tells subscribers who's talking in the voice channels they can see,
    /// for as long as the server runs.
    pub async fn tell_who_is_talking(&self) {
        let mut tick = tokio::time::interval(TALKING_EVERY);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            self.hub
                .publish_all(self.voice.talking(std::time::Instant::now()));
        }
    }

    /// What this server is, for `identity` (none before signing in). Its
    /// version is only for people allowed to see it: it tells anyone what
    /// the server is running.
    async fn info(&self, identity: Option<&str>) -> Outcome<ServerInfo> {
        let shown = match identity {
            Some(identity) => self.db.may_see_version(identity).await?,
            None => false,
        };
        Ok(ServerInfo {
            protocol: selfchat_proto::PROTOCOL_VERSION,
            version: if shown {
                env!("CARGO_PKG_VERSION").into()
            } else {
                String::new()
            },
            features: FEATURES.iter().map(|f| f.to_string()).collect(),
        })
    }
}

/// One connection: the device iroh authenticated, and who it signed in as.
struct Session {
    device: String,
    identity: OnceLock<String>,
    conn: Connection,
}

pub async fn connection(conn: Connection, server: Arc<Server>) {
    let session = Arc::new(Session {
        device: id_string(&conn.remote_id()),
        identity: OnceLock::new(),
        conn: conn.clone(),
    });
    // Voice, while this connection is in a voice channel.
    let voice = {
        let (server, conn) = (server.clone(), conn.clone());
        tokio::spawn(async move {
            while let Ok(datagram) = conn.read_datagram().await {
                server.voice.forward(&conn, &datagram);
            }
        })
    };
    let screens = {
        let (server, conn) = (server.clone(), conn.clone());
        tokio::spawn(async move {
            while let Ok(mut recv) = conn.accept_uni().await {
                let read = recv.read_to_end(selfchat_proto::community_screen::MAX_SCREEN);
                if let Ok(Ok(frame)) = tokio::time::timeout(Duration::from_millis(750), read).await
                {
                    server.voice.screen(&conn, frame);
                }
            }
        })
    };
    while let Ok((send, recv)) = conn.accept_bi().await {
        let (server, session) = (server.clone(), session.clone());
        tokio::spawn(async move {
            if let Err(e) = stream(send, recv, &server, &session).await {
                tracing::debug!(error = %e, "a request stream ended early");
            }
        });
    }
    server
        .devices
        .lock()
        .expect("not poisoned")
        .remove(&conn.stable_id());
    screens.abort();
    voice.abort();
    if let Some(left) = server.voice.leave(&conn) {
        server.hub.publish(left);
    }
    stopped_playing(&server, &conn);
    if let Some(identity) = session.identity.get() {
        if server.hub.depart(identity, conn.stable_id()) {
            presence(&server, identity).await;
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
        Some(Req::Download { file }) => return download(send, &file, server, session).await,
        Some(Req::Upload {
            channel,
            name,
            mime,
            size,
            width,
            height,
        }) => {
            let upload = Upload {
                channel,
                name,
                mime,
                size,
                width,
                height,
            };
            match receive(&mut recv, upload, server, session).await {
                Ok(file) => Res::Uploaded { file },
                Err(fail) => refusal(fail),
            }
        }
        Some(Req::AddEmoji {
            community,
            name,
            mime,
            size,
        }) => match add_emoji(&mut recv, &community, &name, &mime, size, server, session).await {
            Ok(emoji) => Res::Emoji { emoji },
            Err(fail) => refusal(fail),
        },
        Some(Req::SetCommunityPicture {
            community,
            kind,
            mime,
            size,
        }) => match set_picture(&mut recv, &community, kind, &mime, size, server, session).await {
            Ok(()) => Res::Ok,
            Err(fail) => refusal(fail),
        },
        Some(req) => match answer(req, server, session).await {
            Ok(res) => res,
            Err(fail) => refusal(fail),
        },
    };
    write(&mut send, &response).await?;
    send.finish()?;
    Ok(())
}

/// The voice channel someone is in, or why there's nothing to do.
fn voice_channel_of(server: &Server, community: &str, identity: &str) -> Outcome<String> {
    server
        .voice
        .channel_of(community, identity)
        .ok_or_else(|| Fail::Refused(Code::NotFound, "They aren't in a voice channel.".into()))
}

fn refusal(fail: Fail) -> Res {
    match fail {
        Fail::Refused(code, message) => Res::Error { message, code },
        Fail::Server(e) => {
            tracing::warn!(error = %e, "a request failed");
            error(
                Code::Server,
                "Something went wrong on the community server. Try again in a moment.",
            )
        }
    }
}

/// What an upload says about its file.
struct Upload {
    channel: String,
    name: String,
    mime: String,
    size: u64,
    width: Option<u32>,
    height: Option<u32>,
}

/// An upload: checked, its bytes read from the stream, then kept.
async fn receive(
    recv: &mut RecvStream,
    up: Upload,
    server: &Server,
    session: &Session,
) -> Result<selfchat_proto::community::CommunityFile, Fail> {
    let me = signed_in(session)?;
    limit(server, me, Action::Message)?;
    let (community, name, mime) = server
        .db
        .check_upload(&up.channel, me, &up.name, &up.mime, up.size)
        .await?;
    let id = crate::store::new_id();
    if let Err(e) = server.files.receive(&id, recv, up.size).await {
        tracing::debug!(error = %e, "an upload didn't finish");
        return Err(Fail::Refused(
            Code::Invalid,
            "The file didn't finish uploading. Try again.".into(),
        ));
    }
    let added = server
        .db
        .add_file(
            &id,
            &community,
            &up.channel,
            me,
            &name,
            &mime,
            up.size,
            up.width,
            up.height,
        )
        .await;
    match added {
        Ok(file) => {
            server.files.keep(&id).await?;
            Ok(file)
        }
        Err(fail) => {
            server.files.discard(&id).await;
            Err(fail)
        }
    }
}

/// A new emoji: checked, its picture read from the stream, then kept.
async fn add_emoji(
    recv: &mut RecvStream,
    community: &str,
    name: &str,
    mime: &str,
    size: u64,
    server: &Server,
    session: &Session,
) -> Result<selfchat_proto::community::CommunityEmoji, Fail> {
    let me = signed_in(session)?;
    limit(server, me, Action::Message)?;
    server
        .db
        .check_emoji(community, me, name, mime, size)
        .await?;
    let id = crate::store::new_id();
    if let Err(e) = server.files.receive(&id, recv, size).await {
        tracing::debug!(error = %e, "an emoji's picture didn't finish");
        return Err(Fail::Refused(
            Code::Invalid,
            "The picture didn't finish uploading. Try again.".into(),
        ));
    }
    match server
        .db
        .add_emoji(community, me, &id, name, mime, size)
        .await
    {
        Ok((emoji, event)) => {
            server.files.keep(&id).await?;
            server.publish(vec![event]);
            Ok(emoji)
        }
        Err(fail) => {
            server.files.discard(&id).await;
            Err(fail)
        }
    }
}

/// A new picture or banner: checked, read from the stream, then kept in
/// place of the old one.
async fn set_picture(
    recv: &mut RecvStream,
    community: &str,
    kind: PictureKind,
    mime: &str,
    size: u64,
    server: &Server,
    session: &Session,
) -> Outcome<()> {
    let me = signed_in(session)?;
    limit(server, me, Action::Message)?;
    server
        .db
        .check_picture(community, me, kind, mime, size)
        .await?;
    let id = crate::store::new_id();
    if let Err(e) = server.files.receive(&id, recv, size).await {
        tracing::debug!(error = %e, "a community's picture didn't finish");
        return Err(Fail::Refused(
            Code::Invalid,
            "The picture didn't finish uploading. Try again.".into(),
        ));
    }
    match server
        .db
        .set_picture(community, me, kind, &id, mime, size)
        .await
    {
        Ok((old, event)) => {
            server.files.keep(&id).await?;
            if let Some(old) = old {
                server.files.remove(&old).await;
            }
            server.publish(vec![event]);
            Ok(())
        }
        Err(fail) => {
            server.files.discard(&id).await;
            Err(fail)
        }
    }
}

/// A download: the file's frame, then its bytes.
async fn download(
    mut send: SendStream,
    id: &str,
    server: &Server,
    session: &Session,
) -> anyhow::Result<()> {
    let found = match signed_in(session) {
        Ok(me) => server.db.file_for(id, me).await,
        Err(fail) => Err(fail),
    };
    let file = match found {
        Ok(file) if server.files.has(&file.id) => file,
        Ok(_) => {
            write(
                &mut send,
                &error(
                    Code::NotFound,
                    "That file is gone from the community server.",
                ),
            )
            .await?;
            send.finish()?;
            return Ok(());
        }
        Err(fail) => {
            write(&mut send, &refusal(fail)).await?;
            send.finish()?;
            return Ok(());
        }
    };
    write(&mut send, &Res::File { file: file.clone() }).await?;
    server.files.send(&file.id, file.size, &mut send).await?;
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
            server: server
                .info(session.identity.get().map(String::as_str))
                .await?,
        },
        Req::Hello { cert, status } => {
            limit(server, &session.device, Action::SignIn)?;
            let names_this_device =
                cert.device_id().map(|d| d.encode()) == Some(session.device.clone());
            if !names_this_device || !cert.verify() {
                return Err(Fail::Refused(
                    Code::BadCert,
                    "This device's certificate isn't valid.".into(),
                ));
            }
            let (identity, arrived) = {
                let _signing_in = server.sign_ins.read().await;
                if db
                    .device_removals(&cert.identity)
                    .await?
                    .iter()
                    .any(|r| r.refuses(&cert))
                {
                    return Err(Fail::Refused(
                        Code::BadCert,
                        "This device was removed from your account.".into(),
                    ));
                }
                let mut devices = server.devices.lock().expect("not poisoned");
                if session.conn.close_reason().is_some() {
                    return Err(Fail::Refused(
                        Code::BadCert,
                        "The connection has closed.".into(),
                    ));
                }
                let identity = cert.identity.clone();
                if session.identity.set(identity.clone()).is_ok() {
                    devices.insert(session.conn.stable_id(), (cert, session.conn.clone()));
                    let arrived = hub.arrive(&identity, session.conn.stable_id(), status);
                    (identity, arrived)
                } else {
                    if signed_in(session)? != identity {
                        return Err(Fail::Refused(
                            Code::BadCert,
                            "This connection is already signed in to another account.".into(),
                        ));
                    }
                    // A second Hello may bring a newer certificate.
                    if let Some((current, _)) = devices.get_mut(&session.conn.stable_id()) {
                        if current.created_at < cert.created_at {
                            *current = cert;
                        }
                    }
                    let changed = status
                        .is_some_and(|s| hub.set_status(&identity, session.conn.stable_id(), s));
                    (identity, changed)
                }
            };
            if arrived {
                presence(server, &identity).await;
            }
            Res::Welcome {
                server: server.info(Some(&identity)).await?,
                identity,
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
                community: snapshot(server, &summary.id, me).await?,
            }
        }
        Req::Join { code } => {
            let me = signed_in(session)?;
            limit(server, me, Action::Invite)?;
            let (community, event) = db.join(&code, me, hub.shows(me)).await?;
            hub.publish_all(event);
            Res::Community {
                community: snapshot(server, &community, me).await?,
            }
        }
        Req::SetProfile { name, name_color } => {
            let me = signed_in(session)?;
            limit(server, me, Action::Profile)?;
            hub.publish_all(
                db.set_profile(me, &name, name_color.as_deref(), hub.shows(me))
                    .await?,
            );
            Res::Ok
        }
        Req::SetStatus { status } => {
            let me = signed_in(session)?;
            limit(server, me, Action::Status)?;
            if hub.set_status(me, session.conn.stable_id(), status) {
                presence(server, me).await;
            }
            Res::Ok
        }
        Req::SetGame { community, game } => {
            let me = signed_in(session)?;
            limit(server, me, Action::Game)?;
            if db.role(&community, me).await?.is_none() {
                return Err(Fail::Refused(
                    Code::NotFound,
                    "That community isn't here.".into(),
                ));
            }
            if game.as_ref().is_some_and(|g| !g.valid()) {
                return Err(Fail::Refused(
                    Code::Invalid,
                    "That game can't be shown.".into(),
                ));
            }
            let change = hub.set_game(session.conn.stable_id(), &community, me, game);
            hub.publish_all(change.map(playing));
            // It closed while this was being answered: nothing else would
            // forget the game.
            if session.conn.close_reason().is_some() {
                stopped_playing(server, &session.conn);
            }
            Res::Ok
        }
        Req::Leave { community } => {
            server.publish(vec![db.leave(&community, signed_in(session)?).await?]);
            Res::Ok
        }
        Req::MyCommunities => Res::Communities {
            communities: db.my_communities(signed_in(session)?).await?,
        },
        Req::Community { community } => Res::Community {
            community: snapshot(server, &community, signed_in(session)?).await?,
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
        Req::CreatePrivateChannel {
            community,
            name,
            kind,
            category,
            roles,
        } => {
            let (channel, events) = db
                .create_channel_with_roles(
                    &community,
                    signed_in(session)?,
                    &name,
                    kind,
                    category.as_deref(),
                    Some(&roles),
                )
                .await?;
            hub.publish_all(events);
            Res::Channel { channel }
        }
        Req::SetSlowMode { channel, seconds } => {
            let (channel, event) = db
                .set_channel_limit(
                    &channel,
                    signed_in(session)?,
                    selfchat_proto::community::ChannelKind::Text,
                    seconds,
                )
                .await?;
            hub.publish(event);
            Res::Channel { channel }
        }
        Req::SetVoiceQuality { channel, kbps } => {
            let (channel, event) = db
                .set_channel_limit(
                    &channel,
                    signed_in(session)?,
                    selfchat_proto::community::ChannelKind::Voice,
                    kbps,
                )
                .await?;
            hub.publish(event);
            Res::Channel { channel }
        }
        Req::UpdateChannel {
            channel,
            name,
            topic,
            voice_limit,
        } => {
            let (channel, event) = db
                .update_channel(
                    &channel,
                    signed_in(session)?,
                    name.as_deref(),
                    topic.as_deref(),
                    voice_limit,
                )
                .await?;
            hub.publish(event);
            Res::Channel { channel }
        }
        Req::DeleteChannel { channel } => {
            server.publish(db.delete_channel(&channel, signed_in(session)?).await?);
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
        Req::DeleteCategoryWithChannels { category, channels } => {
            server.publish(
                db.delete_category_with_channels(&category, signed_in(session)?, Some(&channels))
                    .await?,
            );
            Res::Ok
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
            files,
            mentions,
        } => {
            let me = signed_in(session)?;
            limit(server, me, Action::Message)?;
            let (message, event) = db
                .send(
                    &channel,
                    me,
                    &text,
                    &nonce,
                    reply_to.as_deref(),
                    &files,
                    &mentions,
                )
                .await?;
            hub.publish_all(event);
            Res::Message { message }
        }
        Req::RemoveDevices { removals } => {
            server.remove_devices(signed_in(session)?, removals).await?;
            Res::Ok
        }
        Req::SetEmbed { message, embed } => {
            let me = signed_in(session)?;
            limit(server, me, Action::Message)?;
            hub.publish(db.set_embed(&message, me, embed).await?);
            Res::Ok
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
        Req::Pin { message, on } => {
            hub.publish_all(db.pin(&message, signed_in(session)?, on).await?);
            Res::Ok
        }
        Req::Pins { channel } => Res::Messages {
            messages: db.pins(&channel, signed_in(session)?).await?,
            more: false,
        },
        // Both use the stream itself; `stream` answers them.
        Req::Upload { .. } | Req::Download { .. } => {
            return Err(Fail::Refused(
                Code::Invalid,
                "Send that on a stream of its own.".into(),
            ))
        }
        Req::Typing { channel } => {
            let me = signed_in(session)?;
            let (community, set) = db.channel_for(&channel, me).await?;
            if !set.contains(&Permission::SendMessages) {
                return Ok(Res::Ok);
            }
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
            server.publish(
                db.remove(&community, signed_in(session)?, &identity, false)
                    .await?
                    .into_iter()
                    .collect(),
            );
            Res::Ok
        }
        Req::Ban {
            community,
            identity,
        } => {
            server.publish(
                db.remove(&community, signed_in(session)?, &identity, true)
                    .await?
                    .into_iter()
                    .collect(),
            );
            Res::Ok
        }
        Req::JoinVoice {
            channel,
            muted,
            sound_off,
        } => {
            let me = signed_in(session)?;
            limit(server, me, Action::Voice)?;
            let seat = db.voice_channel_for(&channel, me).await?;
            let joined = server.voice.join(
                &session.conn,
                Joining {
                    community: &seat.community,
                    channel: &channel,
                    identity: me,
                    muted,
                    sound_off,
                    limit: seat.limit,
                    when_full: seat.when_full,
                },
            )?;
            hub.publish_all(joined.events);
            // A removal or disconnect may have raced the permission check.
            if session.conn.close_reason().is_some() {
                hub.publish_all(server.voice.leave(&session.conn));
                return Err(Fail::Refused(
                    Code::BadCert,
                    "The connection has closed.".into(),
                ));
            }
            // They may have left, been removed, or the channel deleted,
            // between the check above and taking the seat: then nothing
            // else would take them out again.
            if let Err(refused) = db.voice_channel_for(&channel, me).await {
                hub.publish_all(server.voice.leave(&session.conn));
                return Err(refused);
            }
            Res::Voice {
                channel,
                you: joined.you,
                members: joined.members,
            }
        }
        Req::LeaveVoice => {
            signed_in(session)?;
            if let Some(left) = server.voice.leave(&session.conn) {
                hub.publish(left);
            }
            Res::Ok
        }
        Req::VoiceState { muted, sound_off } => {
            signed_in(session)?;
            if let Some(changed) = server.voice.update(&session.conn, muted, sound_off) {
                hub.publish(changed);
            }
            Res::Ok
        }
        Req::MuteInVoice {
            community,
            identity,
            muted,
        } => {
            let me = signed_in(session)?;
            limit(server, me, Action::Voice)?;
            let channel = voice_channel_of(server, &community, &identity)?;
            db.may_in_channel(
                &channel,
                me,
                Permission::MuteOthers,
                "You can't turn off microphones in this voice channel.",
            )
            .await?;
            if let Some(changed) = server.voice.moderate(&community, &identity, muted, me)? {
                hub.publish(changed);
            }
            Res::Ok
        }
        Req::MoveInVoice {
            community,
            identity,
            channel,
        } => {
            let me = signed_in(session)?;
            limit(server, me, Action::Voice)?;
            let from = voice_channel_of(server, &community, &identity)?;
            for place in [&from, &channel] {
                db.may_in_channel(
                    place,
                    me,
                    Permission::MoveOthers,
                    "You can't move people between these voice channels.",
                )
                .await?;
            }
            // Only somewhere they could join themselves.
            let to = db
                .voice_channel_for(&channel, &identity)
                .await
                .map_err(|_| {
                    Fail::Refused(Code::Invalid, "They can't join that voice channel.".into())
                })?;
            if to.community != community {
                return Err(Fail::Refused(
                    Code::NotFound,
                    "There's no such channel.".into(),
                ));
            }
            hub.publish_all(server.voice.move_to(&community, &identity, &channel, me)?);
            // As when joining: the channel may be gone by now.
            if db.voice_channel_for(&channel, &identity).await.is_err() {
                hub.publish_all(server.voice.disconnect(&community, &identity, me).ok());
            }
            Res::Ok
        }
        Req::DisconnectFromVoice {
            community,
            identity,
        } => {
            let me = signed_in(session)?;
            limit(server, me, Action::Voice)?;
            let channel = voice_channel_of(server, &community, &identity)?;
            db.may_in_channel(
                &channel,
                me,
                Permission::MoveOthers,
                "You can't take people out of this voice channel.",
            )
            .await?;
            hub.publish(server.voice.disconnect(&community, &identity, me)?);
            Res::Ok
        }
        Req::Unban {
            community,
            identity,
        } => {
            db.unban(&community, signed_in(session)?, &identity).await?;
            Res::Ok
        }
        Req::CreateRole {
            community,
            name,
            color,
            permissions,
        } => {
            let (role, event) = db
                .create_role(
                    &community,
                    signed_in(session)?,
                    &name,
                    color.as_deref(),
                    &permissions,
                )
                .await?;
            hub.publish(event);
            Res::Role { role }
        }
        Req::UpdateRole {
            community,
            role,
            name,
            color,
            listed,
            permissions,
        } => {
            let (role, events) = db
                .update_role(
                    &community,
                    &role,
                    signed_in(session)?,
                    name.as_deref(),
                    color.as_deref(),
                    listed,
                    permissions.as_deref(),
                    &|i| hub.shows(i),
                )
                .await?;
            hub.publish_all(events);
            Res::Role { role }
        }
        Req::DeleteRole { community, role } => {
            hub.publish_all(
                db.delete_role(&community, &role, signed_in(session)?, &|i| hub.shows(i))
                    .await?,
            );
            Res::Ok
        }
        Req::SetRoleOrder { community, roles } => {
            hub.publish(
                db.set_role_order(&community, signed_in(session)?, &roles)
                    .await?,
            );
            Res::Ok
        }
        Req::SetMemberRoles {
            community,
            identity,
            roles,
        } => {
            hub.publish(
                db.set_member_roles(&community, signed_in(session)?, &identity, &roles, &|i| {
                    hub.shows(i)
                })
                .await?,
            );
            Res::Ok
        }
        Req::SetOverride {
            place,
            who,
            allow,
            deny,
        } => {
            // Someone who can no longer see a channel leaves its voice.
            server.publish(vec![
                db.set_override(&place, signed_in(session)?, &who, &allow, &deny)
                    .await?,
            ]);
            Res::Ok
        }
        Req::FollowCategory { channel, on } => {
            server.publish(vec![
                db.follow_category(&channel, signed_in(session)?, on)
                    .await?,
            ]);
            Res::Ok
        }
        Req::Report {
            community,
            message,
            identity,
            reason,
        } => {
            let me = signed_in(session)?;
            limit(server, me, Action::Report)?;
            hub.publish(
                db.report(
                    &community,
                    me,
                    message.as_deref(),
                    identity.as_deref(),
                    &reason,
                )
                .await?,
            );
            Res::Ok
        }
        Req::Reports { community } => Res::Reports {
            reports: db.reports(&community, signed_in(session)?).await?,
        },
        Req::CloseReport { report } => {
            hub.publish_all(db.close_report(&report, signed_in(session)?).await?);
            Res::Ok
        }
        // Handled in `stream`.
        Req::Search { community, query } => {
            let me = signed_in(session)?;
            limit(server, me, Action::Search)?;
            let (messages, more) = db.search(&community, me, &query).await?;
            Res::Messages { messages, more }
        }
        Req::RenameEmoji { emoji, name } => {
            let me = signed_in(session)?;
            limit(server, me, Action::Message)?;
            let (emoji, event) = db.rename_emoji(&emoji, me, &name).await?;
            server.publish(vec![event]);
            Res::Emoji { emoji }
        }
        Req::RemoveEmoji { emoji } => {
            let me = signed_in(session)?;
            limit(server, me, Action::Message)?;
            let (file, event) = db.remove_emoji(&emoji, me).await?;
            server.files.remove(&file).await;
            server.publish(vec![event]);
            Res::Ok
        }
        Req::RemoveCommunityPicture { community, kind } => {
            let me = signed_in(session)?;
            if let Some((file, event)) = db.remove_picture(&community, me, kind).await? {
                server.files.remove(&file).await;
                server.publish(vec![event]);
            }
            Res::Ok
        }
        Req::Bans { community } => Res::Bans {
            bans: db.bans(&community, signed_in(session)?).await?,
        },
        Req::ModeratorLog {
            community,
            before,
            limit,
        } => {
            let (entries, more) = db
                .moderator_log(&community, signed_in(session)?, before, limit)
                .await?;
            Res::ModeratorLog { entries, more }
        }
        Req::DeleteCommunity { community } => {
            let (files, event) = db.delete_community(&community, signed_in(session)?).await?;
            tracing::info!("a community was deleted by its owner");
            server.publish(vec![event]);
            for file in files {
                server.files.remove(&file).await;
            }
            Res::Ok
        }
        // Handled in `stream`, like an upload.
        Req::AddEmoji { .. } | Req::SetCommunityPicture { .. } => {
            return Err(Fail::Refused(
                Code::Invalid,
                "Send that on a stream of its own.".into(),
            ))
        }
        Req::Subscribe { .. } => error(Code::Invalid, "Subscribe on its own stream."),
    })
}

/// A community as `me` sees it, with who's in its voice channels.
async fn snapshot(
    server: &Server,
    community: &str,
    me: &str,
) -> Outcome<selfchat_proto::community::CommunityState> {
    let mut state = server
        .db
        .snapshot(community, me, &|i| server.hub.shows(i))
        .await?;
    state.voice = server.voice.members_of(community);
    // Only who's in the voice channels they can see.
    state
        .voice
        .retain(|v| state.channels.iter().any(|c| c.id == v.channel));
    state.playing = server.hub.playing(community);
    state
        .playing
        .retain(|p| state.members.iter().any(|m| m.identity == p.identity));
    Ok(state)
}

/// The event that says what someone's playing in a community now.
fn playing((community, identity, game): crate::hub::Change) -> LiveEvent {
    LiveEvent {
        id: 0,
        community,
        at: now_ms(),
        event: EventKind::Playing { identity, game },
    }
}

/// A connection closed: the games it told of are over.
fn stopped_playing(server: &Server, conn: &Connection) {
    let gone = server.hub.forget_games(conn.stable_id());
    server.hub.publish_all(gone.into_iter().map(playing));
}

/// Tells someone's communities how they show now.
async fn presence(server: &Server, identity: &str) {
    let Ok(communities) = server.db.communities_of(identity).await else {
        return;
    };
    let at = now_ms();
    // Read last, so two changes at once both end with the newest.
    let shown = server.hub.shows(identity);
    for community in communities {
        server.hub.publish(LiveEvent {
            id: 0,
            community,
            at,
            event: EventKind::Presence {
                identity: identity.into(),
                online: shown.state != PresenceState::Offline,
                status: Some(shown),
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

    // What they may see in each community, read again whenever a live
    // event could change it. Catching up uses what they may see now.
    let mut sights: HashMap<String, Sight> = HashMap::new();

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
        let full = page.len();
        for event in page {
            sent.insert(event.id);
            last = event.id;
            // Deleted since their communities were read, just now.
            if event.event == EventKind::CommunityDeleted {
                write_deleted(&mut send, &event, &me).await?;
                communities.remove(&event.community);
                sights.remove(&event.community);
                continue;
            }
            if !sights.contains_key(&event.community) {
                let sight = Sight::read(server, &event.community, &me).await?;
                sights.insert(event.community.clone(), sight);
            }
            if let Some(shown) = sights[&event.community].shown(event) {
                write(&mut send, &shown).await?;
            }
        }
        if full < CATCH_UP_PAGE as usize {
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
        let community = event.community.clone();
        if event.event == EventKind::CommunityDeleted {
            write_deleted(&mut send, &event, &me).await?;
            communities.remove(&community);
            sights.remove(&community);
            continue;
        }
        if !sights.contains_key(&community) || Sight::changed_by(&event.event, &me) {
            let mut sight = Sight::read(server, &community, &me).await?;
            if let Some(old) = sights.remove(&community) {
                sight.was = old.channels;
            }
            sights.insert(community.clone(), sight);
        }
        let left = matches!(&event.event, EventKind::MemberLeft { identity } if mine(identity));
        if let Some(shown) = sights[&community].shown(event) {
            write(&mut send, &shown).await?;
        }
        if left {
            communities.remove(&community);
            sights.remove(&community);
        }
    }
    send.finish()?;
    Ok(())
}

/// Tells a subscriber a community was deleted. Apps that don't know that
/// event understand leaving, so it comes too.
async fn write_deleted(send: &mut SendStream, event: &LiveEvent, me: &str) -> anyhow::Result<()> {
    let gone = LiveEvent {
        id: 0,
        community: event.community.clone(),
        at: event.at,
        event: EventKind::MemberLeft {
            identity: me.to_string(),
        },
    };
    write(send, event).await?;
    write(send, &gone).await
}

/// What one subscriber may see in a community.
struct Sight {
    /// The channels they can see.
    channels: HashSet<String>,
    /// The channels they could see before the last change, so people
    /// leaving a channel's voice as it's deleted or hidden still show.
    was: HashSet<String>,
    /// They may change channels, so see every category.
    manage: bool,
    /// They may see reports.
    reports: bool,
}

impl Sight {
    async fn read(server: &Server, community: &str, me: &str) -> anyhow::Result<Self> {
        let set = match server.db.community_permissions(community, me).await {
            Ok(set) => set,
            // Not in it (yet, or any more): nothing.
            Err(Fail::Refused(..)) => Default::default(),
            Err(e) => return Err(fail_to_anyhow(e)),
        };
        Ok(Self {
            channels: server
                .db
                .visible_channels(community, me)
                .await
                .map_err(fail_to_anyhow)?,
            was: HashSet::new(),
            manage: set.contains(&Permission::ManageChannels),
            reports: set.contains(&Permission::ManageMessages),
        })
    }

    /// Whether this event can change what someone sees.
    fn changed_by(event: &EventKind, me: &str) -> bool {
        match event {
            EventKind::RolesChanged { .. }
            | EventKind::ChannelCreated { .. }
            | EventKind::ChannelUpdated { .. }
            | EventKind::CategoryUpdated { .. }
            | EventKind::CategoryDeleted { .. }
            | EventKind::LayoutChanged { .. } => true,
            EventKind::MemberJoined { member } | EventKind::MemberUpdated { member } => {
                member.identity == me
            }
            _ => false,
        }
    }

    fn sees(&self, channel: &str) -> bool {
        self.channels.contains(channel)
    }

    /// The event as this subscriber may have it, if at all. A channel they
    /// can no longer see is deleted, as far as they know.
    fn shown(&self, mut event: LiveEvent) -> Option<LiveEvent> {
        let channel = match &event.event {
            EventKind::MessageNew { message }
            | EventKind::MessageEdited { message }
            | EventKind::MessagePinned { message } => Some(message.channel.as_str()),
            EventKind::MessageDeleted { channel, .. }
            | EventKind::MessagePreview { channel, .. }
            | EventKind::Reaction { channel, .. }
            | EventKind::Typing { channel, .. }
            | EventKind::VoiceTalking { channel, .. } => Some(channel.as_str()),
            EventKind::VoiceLeft { channel, .. } if self.was.contains(channel) => None,
            EventKind::VoiceLeft { channel, .. } => Some(channel.as_str()),
            EventKind::VoiceJoined { member, .. } | EventKind::VoiceUpdated { member, .. } => {
                Some(member.channel.as_str())
            }
            EventKind::ChannelCreated { channel } => Some(channel.id.as_str()),
            EventKind::ReportFiled { .. } | EventKind::ReportClosed { .. } => {
                return self.reports.then_some(event);
            }
            _ => None,
        };
        if channel.is_some_and(|c| !self.sees(c)) {
            return None;
        }
        match &mut event.event {
            EventKind::ChannelUpdated { channel } if !self.sees(&channel.id) => {
                event.event = EventKind::ChannelDeleted {
                    channel: channel.id.clone(),
                };
            }
            EventKind::LayoutChanged { layout } => {
                layout.loose.retain(|c| self.channels.contains(c));
                for category in &mut layout.categories {
                    category.channels.retain(|c| self.channels.contains(c));
                }
                if !self.manage {
                    layout.categories.retain(|c| !c.channels.is_empty());
                }
            }
            _ => {}
        }
        Some(event)
    }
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
    /// Joining voice channels.
    Voice,
    /// Setting your name.
    Profile,
    /// Saying which game you're playing, once per community.
    Game,
    /// Saying your status.
    Status,
    /// Reporting messages and people.
    Report,
    /// Searching messages.
    Search,
}

impl Action {
    /// How many per minute.
    fn per_minute(self) -> u32 {
        match self {
            Action::SignIn => 20,
            Action::Invite => 30,
            Action::Message => 120,
            Action::Voice => 60,
            Action::Profile => 20,
            Action::Game => 240,
            Action::Status => 60,
            Action::Report => 10,
            Action::Search => 60,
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
