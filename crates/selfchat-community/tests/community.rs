//! A community server end to end, over iroh on this machine: signing in,
//! the owner link, invites, messages, live events, catching up, the
//! channel list, and moderation. Alice owns the community; Bob and Carol
//! join it.

use std::sync::Arc;
use std::time::Duration;

use iroh::endpoint::{presets, Connection, RecvStream};
use iroh::{Endpoint, EndpointAddr, RelayMode, SecretKey};
use selfchat_community::db::Db;
use selfchat_community::endpoint::{CommunityEndpoint, EndpointConfig, ALPN};
use selfchat_community::files::Files;
use selfchat_community::key;
use selfchat_community::serve::Server;
use selfchat_proto::call::AudioPacket;
use selfchat_proto::community::{limits, SearchQuery, VoiceAudio, VoiceMember};
use selfchat_proto::community::{
    ChannelKind, CommunityErrorCode as Code, CommunityRequest as Req, CommunityResponse as Res,
    CommunityState, EventKind, InviteLink, Layout, LayoutCategory, LiveEvent, LogEntry,
    ModeratorAction, OverrideTarget, Permission, PictureKind, Role, EVERYONE,
};
use selfchat_proto::device_removal::{DeviceRemoval, MAX_DEVICE_REMOVALS};
use selfchat_proto::dm::{decode_frame_body, encode_frame, frame_len, Embed};
use selfchat_proto::identity::{DeviceCert, DeviceKey, Identity, RecoveryWords};

const WAIT: Duration = Duration::from_secs(10);

struct TestServer {
    dir: tempfile::TempDir,
    url: Option<String>,
    db: Arc<Db>,
    endpoint: CommunityEndpoint,
    files: Files,
}

impl TestServer {
    async fn restart(self) -> Self {
        self.endpoint.shutdown().await;
        drop(self.db);
        start_server(self.dir, self.url, |s| s).await
    }

    /// Tidies the files folder as the server does every hour.
    async fn files_swept(&self) -> usize {
        self.files.sweep(&self.db).await.unwrap()
    }
}

/// SQLite in a temporary folder, or with `SELFCHAT_TEST_POSTGRES_URL` set,
/// a new PostgreSQL database of its own on that server.
async fn server() -> TestServer {
    server_with(|s| s).await
}

/// A server set up by `setup` (a smaller voice channel limit, say).
async fn server_with(setup: impl FnOnce(Server) -> Server) -> TestServer {
    let dir = tempfile::tempdir().unwrap();
    let url = match std::env::var("SELFCHAT_TEST_POSTGRES_URL") {
        Ok(admin) => Some(fresh_postgres(&admin).await),
        Err(_) => None,
    };
    start_server(dir, url, setup).await
}

async fn start_server(
    dir: tempfile::TempDir,
    url: Option<String>,
    setup: impl FnOnce(Server) -> Server,
) -> TestServer {
    let db = Arc::new(Db::open(url.as_deref(), dir.path()).await.unwrap());
    let cfg = EndpointConfig {
        relays: false,
        dht: false,
        mdns: false,
        localhost_only: true,
        port: 0,
    };
    let endpoint = CommunityEndpoint::start(
        key::load_or_make(dir.path()).unwrap(),
        Arc::new(setup(Server::new(
            db.clone(),
            Files::new(dir.path().join("files")).unwrap(),
        ))),
        cfg,
    )
    .await
    .unwrap();
    TestServer {
        files: Files::new(dir.path().join("files")).unwrap(),
        dir,
        url,
        db,
        endpoint,
    }
}

async fn fresh_postgres(admin: &str) -> String {
    use sqlx::Executor;
    sqlx::any::install_default_drivers();
    let name = format!(
        "community_test_{}",
        selfchat_community::store::new_id()
            .to_lowercase()
            .replace(['-', '_'], "")
    );
    let pool = sqlx::AnyPool::connect(admin).await.unwrap();
    pool.execute(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .await
        .unwrap();
    pool.close().await;
    let (base, _) = admin.rsplit_once('/').unwrap();
    format!("{base}/{name}")
}

/// One person's device, connected to the server.
struct App {
    ep: Endpoint,
    conn: Connection,
    identity: Identity,
    cert: DeviceCert,
}

impl App {
    /// A new person with one device, signed in.
    async fn new(server: &TestServer) -> App {
        let app = Self::connect(
            server,
            RecoveryWords::generate().identity(),
            DeviceKey::generate(),
        )
        .await;
        app.sign_in().await;
        app
    }

    async fn connect(server: &TestServer, identity: Identity, device: DeviceKey) -> App {
        let cert = identity.certify(&device, 1);
        let ep = Endpoint::builder(presets::Minimal)
            .secret_key(SecretKey::from_bytes(&device.to_bytes()))
            .relay_mode(RelayMode::Disabled)
            .clear_ip_transports()
            .bind_addr("127.0.0.1:0")
            .unwrap()
            .bind()
            .await
            .unwrap();
        let addr: EndpointAddr = server.endpoint.addr();
        let conn = tokio::time::timeout(WAIT, ep.connect(addr, ALPN))
            .await
            .unwrap()
            .unwrap();
        App {
            ep,
            conn,
            identity,
            cert,
        }
    }

    fn id(&self) -> String {
        self.identity.id().encode()
    }

    async fn sign_in(&self) {
        match self
            .ask(Req::Hello {
                cert: self.cert.clone(),
                status: None,
            })
            .await
        {
            Res::Welcome { identity, .. } => assert_eq!(identity, self.id()),
            other => panic!("not welcomed: {other:?}"),
        }
    }

    async fn ask(&self, req: Req) -> Res {
        let (mut send, mut recv) = self.conn.open_bi().await.unwrap();
        send.write_all(&encode_frame(&req).unwrap()).await.unwrap();
        send.finish().unwrap();
        read(&mut recv).await
    }

    /// A request that must succeed.
    async fn ok(&self, req: Req) -> Res {
        let res = self.ask(req).await;
        assert!(!matches!(res, Res::Error { .. }), "refused: {res:?}");
        res
    }

    /// A request that must be refused with `code`.
    async fn refused(&self, req: Req, code: Code) {
        match self.ask(req).await {
            Res::Error { code: got, message } => {
                assert_eq!(got, code, "{message}");
                assert!(!message.is_empty());
            }
            other => panic!("not refused: {other:?}"),
        }
    }

    async fn subscribe(&self, after: u64) -> RecvStream {
        let (mut send, mut recv) = self.conn.open_bi().await.unwrap();
        send.write_all(&encode_frame(&Req::Subscribe { after }).unwrap())
            .await
            .unwrap();
        // Keep `send` open: closing it would end the subscription.
        std::mem::forget(send);
        assert!(matches!(
            read::<Res>(&mut recv).await,
            Res::Subscribed { .. }
        ));
        recv
    }

    async fn close(self) {
        self.conn.close(0u32.into(), b"bye");
        self.ep.close().await;
    }
}

async fn read<T: for<'de> serde::Deserialize<'de>>(recv: &mut RecvStream) -> T {
    let mut header = [0u8; 4];
    tokio::time::timeout(WAIT, recv.read_exact(&mut header))
        .await
        .expect("in time")
        .unwrap();
    let mut body = vec![0u8; frame_len(header).unwrap()];
    recv.read_exact(&mut body).await.unwrap();
    decode_frame_body(&body).unwrap()
}

/// The next event that's kept: not presence or typing.
async fn next_event(recv: &mut RecvStream) -> LiveEvent {
    loop {
        let event: LiveEvent = read(recv).await;
        if !matches!(
            event.event,
            EventKind::Presence { .. } | EventKind::Typing { .. }
        ) {
            return event;
        }
    }
}

fn community_key() -> String {
    DeviceKey::generate().public().encode()
}

/// Alice makes a community from an owner token.
async fn alices_community(server: &TestServer, alice: &App) -> CommunityState {
    let token = server
        .db
        .new_owner_token(Duration::from_secs(60))
        .await
        .unwrap();
    match alice
        .ok(Req::CreateCommunity {
            token,
            key: community_key(),
            name: " Book club ".into(),
        })
        .await
    {
        Res::Community { community } => community,
        other => panic!("{other:?}"),
    }
}

async fn invite_code(alice: &App, community: &str, max_uses: Option<u32>) -> String {
    match alice
        .ok(Req::CreateInvite {
            community: community.into(),
            max_uses,
            expires_at: None,
        })
        .await
    {
        Res::CreatedInvite { invite } => {
            assert_eq!(InviteLink::decode(&invite.link).unwrap().code, invite.code);
            invite.code
        }
        other => panic!("{other:?}"),
    }
}

async fn join(app: &App, code: &str) -> CommunityState {
    match app.ok(Req::Join { code: code.into() }).await {
        Res::Community { community } => community,
        other => panic!("{other:?}"),
    }
}

fn general(c: &CommunityState) -> String {
    c.channels
        .iter()
        .find(|ch| ch.name == "general")
        .unwrap()
        .id
        .clone()
}

async fn send(app: &App, channel: &str, text: &str, nonce: &str) -> String {
    match app
        .ok(Req::Send {
            channel: channel.into(),
            text: text.into(),
            nonce: nonce.into(),
            reply_to: None,
            files: vec![],
            mentions: vec![],
        })
        .await
    {
        Res::Message { message } => message.id,
        other => panic!("{other:?}"),
    }
}

impl App {
    /// Uploads `bytes` as a file for `channel`.
    async fn upload(&self, channel: &str, name: &str, bytes: &[u8]) -> Res {
        let (mut send, mut recv) = self.conn.open_bi().await.unwrap();
        let req = Req::Upload {
            channel: channel.into(),
            name: name.into(),
            mime: "image/png".into(),
            size: bytes.len() as u64,
            width: Some(2),
            height: Some(1),
        };
        send.write_all(&encode_frame(&req).unwrap()).await.unwrap();
        // A refused upload may stop reading before every byte is sent.
        let _ = send.write_all(bytes).await;
        let _ = send.finish();
        read(&mut recv).await
    }

    /// Downloads a file: its frame, then its bytes.
    async fn download(&self, file: &str) -> Result<Vec<u8>, Code> {
        let (mut send, mut recv) = self.conn.open_bi().await.unwrap();
        send.write_all(&encode_frame(&Req::Download { file: file.into() }).unwrap())
            .await
            .unwrap();
        send.finish().unwrap();
        match read::<Res>(&mut recv).await {
            Res::File { file } => {
                let mut bytes = vec![0u8; file.size as usize];
                recv.read_exact(&mut bytes).await.unwrap();
                Ok(bytes)
            }
            Res::Error { code, .. } => Err(code),
            other => panic!("{other:?}"),
        }
    }
}

#[tokio::test]
async fn files_pins_and_mentions() {
    let server = server().await;
    let alice = App::new(&server).await;
    let bob = App::new(&server).await;
    let carol = App::new(&server).await;
    let community = alices_community(&server, &alice).await;
    let channel = general(&community);
    join(
        &bob,
        &invite_code(&alice, &community.summary.id, None).await,
    )
    .await;

    // Bob uploads a picture and sends it with a mention of Alice (and of
    // Carol, who isn't in the community, so she's left out).
    let picture: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();
    let file = match bob.upload(&channel, "dir/photo.png", &picture).await {
        Res::Uploaded { file } => file,
        other => panic!("{other:?}"),
    };
    assert_eq!(
        (file.name.as_str(), file.size, file.width),
        ("photo.png", 300_000, Some(2))
    );
    // Until it's in a message, only Bob can fetch it.
    assert_eq!(alice.download(&file.id).await, Err(Code::NotFound));
    let message = match bob
        .ok(Req::Send {
            channel: channel.clone(),
            text: String::new(),
            nonce: "n1".into(),
            reply_to: None,
            files: vec![file.id.clone()],
            mentions: vec![alice.id(), carol.id()],
        })
        .await
    {
        Res::Message { message } => message,
        other => panic!("{other:?}"),
    };
    assert_eq!(message.files, vec![file.clone()]);
    assert_eq!(message.mentions, vec![alice.id()]);
    assert_eq!(alice.download(&file.id).await.unwrap(), picture);
    assert_eq!(
        carol.download(&file.id).await,
        Err(Code::NotFound),
        "not in the community"
    );
    // A file goes in one message only.
    bob.refused(
        Req::Send {
            channel: channel.clone(),
            text: "again".into(),
            nonce: "n2".into(),
            reply_to: None,
            files: vec![file.id.clone()],
            mentions: vec![],
        },
        Code::NotFound,
    )
    .await;
    // The history has it all.
    match alice
        .ok(Req::Messages {
            channel: channel.clone(),
            before: None,
            limit: 10,
        })
        .await
    {
        Res::Messages { messages, .. } => {
            assert_eq!(messages[0].files, vec![file.clone()]);
            assert_eq!(messages[0].mentions, vec![alice.id()]);
        }
        other => panic!("{other:?}"),
    }
    // Too big is refused before any bytes are read.
    match bob
        .ask(Req::Upload {
            channel: channel.clone(),
            name: "big".into(),
            mime: "x/y".into(),
            size: 200 * 1024 * 1024,
            width: None,
            height: None,
        })
        .await
    {
        Res::Error { code, .. } => assert_eq!(code, Code::Invalid),
        other => panic!("{other:?}"),
    }

    // Pins: owners and moderators only, with an event and a list.
    let mut live = bob.subscribe(server.db.latest_event().await.unwrap()).await;
    bob.refused(
        Req::Pin {
            message: message.id.clone(),
            on: true,
        },
        Code::NotAllowed,
    )
    .await;
    alice
        .ok(Req::Pin {
            message: message.id.clone(),
            on: true,
        })
        .await;
    match next_event(&mut live).await.event {
        EventKind::MessagePinned { message: m } => assert_eq!(m.pinned.unwrap().by, alice.id()),
        other => panic!("{other:?}"),
    }
    let text = send(&alice, &channel, "Meeting on the 14th", "a1").await;
    next_event(&mut live).await;
    alice
        .ok(Req::Pin {
            message: text.clone(),
            on: true,
        })
        .await;
    next_event(&mut live).await;
    match bob
        .ok(Req::Pins {
            channel: channel.clone(),
        })
        .await
    {
        Res::Messages { messages, more } => {
            assert!(!more);
            let ids: Vec<&str> = messages.iter().map(|m| m.id.as_str()).collect();
            assert_eq!(
                ids,
                vec![text.as_str(), message.id.as_str()],
                "newest pin first"
            );
        }
        other => panic!("{other:?}"),
    }
    alice
        .ok(Req::Pin {
            message: text.clone(),
            on: false,
        })
        .await;
    match bob
        .ok(Req::Pins {
            channel: channel.clone(),
        })
        .await
    {
        Res::Messages { messages, .. } => assert_eq!(messages.len(), 1),
        other => panic!("{other:?}"),
    }

    // Deleting the message takes its file with it.
    alice
        .ok(Req::Delete {
            message: message.id.clone(),
        })
        .await;
    assert_eq!(server.files_swept().await, 1);
    assert_eq!(bob.download(&file.id).await, Err(Code::NotFound));
}

#[tokio::test]
async fn signing_in_needs_this_devices_certificate() {
    let server = server().await;
    let words = RecoveryWords::generate();
    let app = App::connect(&server, words.identity(), DeviceKey::generate()).await;
    assert!(
        matches!(app.ask(Req::Info).await, Res::Info { .. }),
        "info works before signing in"
    );
    app.refused(Req::MyCommunities, Code::SignInFirst).await;
    // A real certificate, but for another device.
    let other = words.identity().certify(&DeviceKey::generate(), 1);
    app.refused(
        Req::Hello {
            cert: other,
            status: None,
        },
        Code::BadCert,
    )
    .await;
    // A certificate for this device signed by someone else's identity.
    let mut forged = app.cert.clone();
    forged.identity = RecoveryWords::generate().identity().id().encode();
    app.refused(
        Req::Hello {
            cert: forged,
            status: None,
        },
        Code::BadCert,
    )
    .await;
    app.sign_in().await;
    assert!(
        matches!(app.ok(Req::MyCommunities).await, Res::Communities { communities } if communities.is_empty())
    );
    app.close().await;
}

#[tokio::test]
async fn an_owner_link_creates_a_community_once() {
    let server = server().await;
    let alice = App::new(&server).await;
    let token = server
        .db
        .new_owner_token(Duration::from_secs(60))
        .await
        .unwrap();
    alice
        .refused(
            Req::CreateCommunity {
                token: token.clone(),
                key: "not a key".into(),
                name: "Book club".into(),
            },
            Code::Invalid,
        )
        .await;
    alice
        .refused(
            Req::CreateCommunity {
                token: token.clone(),
                key: community_key(),
                name: "  ".into(),
            },
            Code::Invalid,
        )
        .await;
    let community = match alice
        .ok(Req::CreateCommunity {
            token: token.clone(),
            key: community_key(),
            name: "Book club".into(),
        })
        .await
    {
        Res::Community { community } => community,
        other => panic!("{other:?}"),
    };
    assert_eq!(community.summary.name, "Book club");
    assert_eq!(community.summary.members, 1);
    assert_eq!(community.role, Role::Owner);
    assert_eq!(community.channels.len(), 1, "one channel to start");
    assert_eq!(community.layout.loose, vec![general(&community)]);
    assert!(community.members[0].online);
    alice
        .refused(
            Req::CreateCommunity {
                token,
                key: community_key(),
                name: "Again".into(),
            },
            Code::Expired,
        )
        .await;
    alice.close().await;
}

#[tokio::test]
async fn invites_messages_and_live_events() {
    let server = server().await;
    let alice = App::new(&server).await;
    let community = alices_community(&server, &alice).await;
    let id = community.summary.id.clone();
    let channel = general(&community);

    // Bob previews before signing in, then joins with a one-use invite.
    let code = invite_code(&alice, &id, Some(1)).await;
    let bob = App::connect(
        &server,
        RecoveryWords::generate().identity(),
        DeviceKey::generate(),
    )
    .await;
    match bob.ok(Req::PreviewInvite { code: code.clone() }).await {
        Res::Invite { preview } => {
            assert_eq!(preview.community.name, "Book club");
            assert_eq!(preview.community.members, 1);
            assert!(!preview.joined);
        }
        other => panic!("{other:?}"),
    }
    bob.refused(Req::Join { code: code.clone() }, Code::SignInFirst)
        .await;
    bob.sign_in().await;
    let mut alice_live = alice.subscribe(community.latest).await;
    let joined = join(&bob, &code).await;
    assert_eq!(joined.role, Role::Member);
    assert_eq!(joined.summary.members, 2);
    let event = next_event(&mut alice_live).await;
    assert!(
        matches!(&event.event, EventKind::MemberJoined { member } if member.identity == bob.id())
    );
    // Joining again is harmless; the invite was used up for anyone else.
    join(&bob, &code).await;
    let carol = App::new(&server).await;
    carol.refused(Req::Join { code }, Code::Expired).await;
    carol
        .refused(
            Req::Community {
                community: id.clone(),
            },
            Code::NotFound,
        )
        .await;
    carol
        .refused(
            Req::Messages {
                channel: channel.clone(),
                before: None,
                limit: 10,
            },
            Code::NotFound,
        )
        .await;

    // Alice writes; Bob sees it live, then his typing reaches Alice.
    let mut bob_live = bob.subscribe(joined.latest).await;
    let first = send(&alice, &channel, "Hi Bob", "a1").await;
    let event = next_event(&mut bob_live).await;
    assert!(
        matches!(&event.event, EventKind::MessageNew { message } if message.id == first && message.text == "Hi Bob")
    );
    assert!(event.id > 0);
    bob.ok(Req::Typing {
        channel: channel.clone(),
    })
    .await;
    loop {
        let event: LiveEvent = read(&mut alice_live).await;
        if let EventKind::Typing { by, .. } = &event.event {
            assert_eq!(by, &bob.id());
            assert_eq!(event.id, 0, "typing isn't kept");
            break;
        }
    }

    // Sending again with the same nonce doesn't post twice.
    let reply = send(&bob, &channel, "Hi Alice", "b1").await;
    assert_eq!(send(&bob, &channel, "Hi Alice", "b1").await, reply);
    let event = next_event(&mut bob_live).await;
    assert!(matches!(&event.event, EventKind::MessageNew { message } if message.id == reply));

    // Reactions, edits and deletes, with who may do what.
    alice
        .ok(Req::React {
            message: reply.clone(),
            emoji: "👍".into(),
            on: true,
        })
        .await;
    alice
        .ok(Req::React {
            message: reply.clone(),
            emoji: "👍".into(),
            on: true,
        })
        .await;
    let event = next_event(&mut bob_live).await;
    assert!(matches!(&event.event, EventKind::Reaction { emoji, on: true, .. } if emoji == "👍"));
    bob.refused(
        Req::Edit {
            message: first.clone(),
            text: "No".into(),
        },
        Code::NotAllowed,
    )
    .await;
    bob.refused(
        Req::Delete {
            message: first.clone(),
        },
        Code::NotAllowed,
    )
    .await;
    bob.ok(Req::Edit {
        message: reply.clone(),
        text: "Hi Alice, hello".into(),
    })
    .await;
    let event = next_event(&mut bob_live).await;
    assert!(
        matches!(&event.event, EventKind::MessageEdited { message } if message.edited_at.is_some() && message.reactions.len() == 1)
    );
    alice
        .ok(Req::Delete {
            message: reply.clone(),
        })
        .await;
    let event = next_event(&mut bob_live).await;
    assert!(matches!(&event.event, EventKind::MessageDeleted { message, .. } if *message == reply));

    // Pages of history, newest first.
    for i in 0..5 {
        send(&alice, &channel, &format!("Page {i}"), &format!("p{i}")).await;
    }
    let (page, more) = match bob
        .ok(Req::Messages {
            channel: channel.clone(),
            before: None,
            limit: 3,
        })
        .await
    {
        Res::Messages { messages, more } => (messages, more),
        other => panic!("{other:?}"),
    };
    assert_eq!(
        page.iter().map(|m| m.text.as_str()).collect::<Vec<_>>(),
        ["Page 4", "Page 3", "Page 2"]
    );
    assert!(more);
    let rest = match bob
        .ok(Req::Messages {
            channel: channel.clone(),
            before: Some(page[2].id.clone()),
            limit: 10,
        })
        .await
    {
        Res::Messages { messages, more } => {
            assert!(!more);
            messages
        }
        other => panic!("{other:?}"),
    };
    assert_eq!(
        rest.iter().map(|m| m.text.as_str()).collect::<Vec<_>>(),
        ["Page 1", "Page 0", "Hi Bob"]
    );

    for app in [alice, bob, carol] {
        app.close().await;
    }
}

#[tokio::test]
async fn catching_up_after_being_offline() {
    let server = server().await;
    let alice = App::new(&server).await;
    let community = alices_community(&server, &alice).await;
    let channel = general(&community);
    let code = invite_code(&alice, &community.summary.id, None).await;
    let words = RecoveryWords::generate();
    let device = DeviceKey::generate();
    let bob = App::connect(
        &server,
        words.identity(),
        DeviceKey::from_bytes(&device.to_bytes()),
    )
    .await;
    bob.sign_in().await;
    let joined = join(&bob, &code).await;
    let seen = joined.latest;
    bob.close().await;

    send(&alice, &channel, "While you were away", "a1").await;
    send(&alice, &channel, "And this", "a2").await;

    // Bob's other device signs in as the same member, and catches up.
    let laptop = App::connect(&server, words.identity(), DeviceKey::generate()).await;
    laptop.sign_in().await;
    let mut live = laptop.subscribe(seen).await;
    let texts: Vec<String> = [next_event(&mut live).await, next_event(&mut live).await]
        .into_iter()
        .map(|e| match e.event {
            EventKind::MessageNew { message } => message.text,
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(texts, ["While you were away", "And this"]);
    // Then live again.
    send(&alice, &channel, "Welcome back", "a3").await;
    assert!(
        matches!(next_event(&mut live).await.event, EventKind::MessageNew { message } if message.text == "Welcome back")
    );
    alice.close().await;
    laptop.close().await;
}

#[tokio::test]
async fn the_channel_list_can_only_be_rearranged_whole() {
    let server = server().await;
    let alice = App::new(&server).await;
    let community = alices_community(&server, &alice).await;
    let id = community.summary.id.clone();
    let general = general(&community);
    let bob = App::new(&server).await;
    join(&bob, &invite_code(&alice, &id, None).await).await;
    bob.refused(
        Req::CreateChannel {
            community: id.clone(),
            name: "mine".into(),
            kind: ChannelKind::Text,
            category: None,
        },
        Code::NotAllowed,
    )
    .await;

    let category = match alice
        .ok(Req::CreateCategory {
            community: id.clone(),
            name: "Talk".into(),
        })
        .await
    {
        Res::Category { category } => category.id,
        other => panic!("{other:?}"),
    };
    let voice = match alice
        .ok(Req::CreateChannel {
            community: id.clone(),
            name: "Quiet corner".into(),
            kind: ChannelKind::Voice,
            category: Some(category.clone()),
        })
        .await
    {
        Res::Channel { channel } => channel.id,
        other => panic!("{other:?}"),
    };
    // A layout missing a channel is refused; a whole one is kept.
    let partial = Layout {
        loose: vec![],
        categories: vec![LayoutCategory {
            id: category.clone(),
            channels: vec![voice.clone()],
        }],
    };
    alice
        .refused(
            Req::SetLayout {
                community: id.clone(),
                layout: partial,
            },
            Code::Invalid,
        )
        .await;
    let whole = Layout {
        loose: vec![],
        categories: vec![LayoutCategory {
            id: category.clone(),
            channels: vec![voice.clone(), general.clone()],
        }],
    };
    alice
        .ok(Req::SetLayout {
            community: id.clone(),
            layout: whole.clone(),
        })
        .await;
    let state = match bob
        .ok(Req::Community {
            community: id.clone(),
        })
        .await
    {
        Res::Community { community } => community,
        other => panic!("{other:?}"),
    };
    assert_eq!(state.layout, whole);
    // Deleting the category moves its channels above every category.
    alice.ok(Req::DeleteCategory { category }).await;
    let state = match bob
        .ok(Req::Community {
            community: id.clone(),
        })
        .await
    {
        Res::Community { community } => community,
        other => panic!("{other:?}"),
    };
    assert_eq!(state.layout.loose, vec![voice, general]);
    assert!(state.categories.is_empty());
    alice.close().await;
    bob.close().await;
}

#[tokio::test]
async fn a_banned_person_cant_come_back() {
    let server = server().await;
    let alice = App::new(&server).await;
    let community = alices_community(&server, &alice).await;
    let id = community.summary.id.clone();
    let bob = App::new(&server).await;
    let joined = join(&bob, &invite_code(&alice, &id, None).await).await;
    let mut live = bob.subscribe(joined.latest).await;
    bob.refused(
        Req::Ban {
            community: id.clone(),
            identity: alice.id(),
        },
        Code::NotAllowed,
    )
    .await;
    alice
        .refused(
            Req::Leave {
                community: id.clone(),
            },
            Code::NotAllowed,
        )
        .await;
    alice
        .ok(Req::Ban {
            community: id.clone(),
            identity: bob.id(),
        })
        .await;
    assert!(
        matches!(next_event(&mut live).await.event, EventKind::MemberLeft { identity } if identity == bob.id())
    );
    bob.refused(
        Req::Community {
            community: id.clone(),
        },
        Code::NotFound,
    )
    .await;
    bob.refused(
        Req::Join {
            code: invite_code(&alice, &id, None).await,
        },
        Code::Banned,
    )
    .await;
    alice
        .ok(Req::Unban {
            community: id.clone(),
            identity: bob.id(),
        })
        .await;
    join(&bob, &invite_code(&alice, &id, None).await).await;
    alice.close().await;
    bob.close().await;
}

// Voice channels -----------------------------------------------------------------

/// The next voice event (joined, updated, left), skipping the rest.
async fn next_voice(recv: &mut RecvStream) -> EventKind {
    loop {
        let event: LiveEvent = read(recv).await;
        if matches!(
            event.event,
            EventKind::VoiceJoined { .. }
                | EventKind::VoiceUpdated { .. }
                | EventKind::VoiceLeft { .. }
        ) {
            return event.event;
        }
    }
}

/// The next word on who's talking, skipping the rest.
async fn next_talking(recv: &mut RecvStream) -> (String, Vec<String>) {
    loop {
        let event: LiveEvent = read(recv).await;
        if let EventKind::VoiceTalking { channel, talking } = event.event {
            return (channel, talking);
        }
    }
}

impl App {
    async fn join_voice(&self, channel: &str) -> (VoiceMember, Vec<VoiceMember>) {
        match self
            .ok(Req::JoinVoice {
                channel: channel.into(),
                muted: false,
                sound_off: false,
            })
            .await
        {
            Res::Voice { you, members, .. } => (you, members),
            other => panic!("{other:?}"),
        }
    }

    fn speak(&self, seq: u32) {
        let opus = [seq as u8; 40];
        self.conn
            .send_datagram(AudioPacket { seq, opus: &opus }.encode().into())
            .unwrap();
    }

    /// The next voice that reaches this device: (whose number, sequence).
    async fn hears(&self) -> (u32, u32) {
        let datagram = tokio::time::timeout(WAIT, self.conn.read_datagram())
            .await
            .expect("voice in time")
            .unwrap();
        let voice = VoiceAudio::decode(&datagram).expect("a VoiceAudio");
        assert_eq!(voice.opus, &[voice.seq as u8; 40][..], "the voice as sent");
        (voice.from, voice.seq)
    }

    /// Nothing reaches this device for a moment.
    async fn hears_nothing(&self) {
        let got = tokio::time::timeout(Duration::from_millis(400), self.conn.read_datagram()).await;
        assert!(got.is_err(), "heard something: {got:?}");
    }
}

#[tokio::test]
async fn voice_channels_pass_voice_on_to_the_others() {
    let server = server_with(|s| s.with_voice_limit(2)).await;
    let alice = App::new(&server).await;
    let community = alices_community(&server, &alice).await;
    let code = invite_code(&alice, &community.summary.id, None).await;
    let bobs_words = RecoveryWords::generate();
    let bob = App::connect(&server, bobs_words.identity(), DeviceKey::generate()).await;
    bob.sign_in().await;
    let (carol, dave) = (App::new(&server).await, App::new(&server).await);
    for app in [&bob, &carol, &dave] {
        join(app, &code).await;
    }
    let lounge = match alice
        .ok(Req::CreateChannel {
            community: community.summary.id.clone(),
            name: "Lounge".into(),
            kind: ChannelKind::Voice,
            category: None,
        })
        .await
    {
        Res::Channel { channel } => channel.id,
        other => panic!("{other:?}"),
    };
    // Carol watches without joining.
    let mut watch = carol.subscribe(0).await;
    alice
        .refused(
            Req::JoinVoice {
                channel: general(&community),
                muted: false,
                sound_off: false,
            },
            Code::Invalid,
        )
        .await;

    // Alice and Bob join; the channel takes two, so Dave can't.
    let (a, members) = alice.join_voice(&lounge).await;
    assert_eq!((members.len(), a.identity.clone()), (1, alice.id()));
    assert!(
        matches!(next_voice(&mut watch).await, EventKind::VoiceJoined { member, .. } if member.identity == alice.id())
    );
    let (b, members) = bob.join_voice(&lounge).await;
    assert_eq!(members.len(), 2);
    assert_ne!(a.id, b.id);
    assert!(
        matches!(next_voice(&mut watch).await, EventKind::VoiceJoined { member, .. } if member.identity == bob.id())
    );
    dave.refused(
        Req::JoinVoice {
            channel: lounge.clone(),
            muted: false,
            sound_off: false,
        },
        Code::Full,
    )
    .await;
    match carol
        .ok(Req::Community {
            community: community.summary.id.clone(),
        })
        .await
    {
        Res::Community { community } => {
            let mut who: Vec<&str> = community
                .voice
                .iter()
                .map(|m| m.identity.as_str())
                .collect();
            who.sort();
            let mut want = vec![alice.id(), bob.id()];
            want.sort();
            assert_eq!(who, want, "a fresh read shows who's in voice");
        }
        other => panic!("{other:?}"),
    }

    // Alice speaks: Bob hears her, by her number; Carol, outside, hears nothing.
    alice.speak(1);
    assert_eq!(bob.hears().await, (a.id, 1));
    // Carol sees who's talking all the same, and when they stop.
    assert_eq!(
        next_talking(&mut watch).await,
        (lounge.clone(), vec![alice.id()])
    );
    assert_eq!(next_talking(&mut watch).await, (lounge.clone(), vec![]));
    carol.hears_nothing().await;
    alice.hears_nothing().await;
    bob.speak(2);
    assert_eq!(alice.hears().await, (b.id, 2));

    // Bob turns his sound off: he's sent nothing, and everyone sees it.
    bob.ok(Req::VoiceState {
        muted: false,
        sound_off: true,
    })
    .await;
    assert!(
        matches!(next_voice(&mut watch).await, EventKind::VoiceUpdated { member, .. } if member.sound_off && member.identity == bob.id())
    );
    alice.speak(3);
    bob.hears_nothing().await;
    // Alice mutes: nothing of hers is passed on, even to Bob with sound on again.
    bob.ok(Req::VoiceState {
        muted: false,
        sound_off: false,
    })
    .await;
    alice
        .ok(Req::VoiceState {
            muted: true,
            sound_off: false,
        })
        .await;
    next_voice(&mut watch).await;
    next_voice(&mut watch).await;
    alice.speak(4);
    bob.hears_nothing().await;
    alice
        .ok(Req::VoiceState {
            muted: false,
            sound_off: false,
        })
        .await;
    next_voice(&mut watch).await;

    // Bob's other device joins: one voice channel per person, so it moves him.
    let bob2 = App::connect(&server, bobs_words.identity(), DeviceKey::generate()).await;
    bob2.sign_in().await;
    let (b2, members) = bob2.join_voice(&lounge).await;
    assert_eq!(members.len(), 2, "still two people");
    assert!(
        matches!(next_voice(&mut watch).await, EventKind::VoiceLeft { identity, .. } if identity == bob.id())
    );
    assert!(
        matches!(next_voice(&mut watch).await, EventKind::VoiceJoined { member, .. } if member.id == b2.id)
    );
    alice.speak(5);
    assert_eq!(bob2.hears().await, (a.id, 5));
    bob.hears_nothing().await;

    // Removing Bob from the community takes him out of voice too.
    alice
        .ok(Req::Remove {
            community: community.summary.id.clone(),
            identity: bob.id(),
        })
        .await;
    assert!(
        matches!(next_voice(&mut watch).await, EventKind::VoiceLeft { identity, .. } if identity == bob.id())
    );
    alice.speak(6);
    bob2.hears_nothing().await;

    // Deleting the voice channel empties it.
    dave.join_voice(&lounge).await;
    next_voice(&mut watch).await;
    alice
        .ok(Req::DeleteChannel {
            channel: lounge.clone(),
        })
        .await;
    let mut gone = vec![];
    for _ in 0..2 {
        match next_voice(&mut watch).await {
            EventKind::VoiceLeft {
                identity, channel, ..
            } => {
                assert_eq!(channel, lounge);
                gone.push(identity);
            }
            other => panic!("{other:?}"),
        }
    }
    gone.sort();
    let mut want = vec![alice.id(), dave.id()];
    want.sort();
    assert_eq!(gone, want);

    // Closing the connection leaves: Dave joins a new voice channel and goes.
    let den = match alice
        .ok(Req::CreateChannel {
            community: community.summary.id.clone(),
            name: "Den".into(),
            kind: ChannelKind::Voice,
            category: None,
        })
        .await
    {
        Res::Channel { channel } => channel.id,
        other => panic!("{other:?}"),
    };
    dave.join_voice(&den).await;
    next_voice(&mut watch).await;
    let dave_id = dave.id();
    dave.close().await;
    assert!(
        matches!(next_voice(&mut watch).await, EventKind::VoiceLeft { identity, channel, .. } if identity == dave_id && channel == den)
    );
}

#[tokio::test]
async fn moderators_mute_move_and_disconnect_and_channels_can_have_limits() {
    let server = server().await;
    let alice = App::new(&server).await;
    let community = alices_community(&server, &alice).await;
    let id = community.summary.id.clone();
    let code = invite_code(&alice, &id, None).await;
    let (bob, carol) = (App::new(&server).await, App::new(&server).await);
    for app in [&bob, &carol] {
        join(app, &code).await;
    }
    let voice_channel = |name: &'static str| {
        let alice = &alice;
        let id = id.clone();
        async move {
            match alice
                .ok(Req::CreateChannel {
                    community: id,
                    name: name.into(),
                    kind: ChannelKind::Voice,
                    category: None,
                })
                .await
            {
                Res::Channel { channel } => channel.id,
                other => panic!("{other:?}"),
            }
        }
    };
    let lounge = voice_channel("Lounge").await;
    let den = voice_channel("Den").await;
    let mut watch = carol.subscribe(0).await;

    // The lounge takes one person; the owner may still join it full.
    match alice
        .ok(Req::UpdateChannel {
            channel: lounge.clone(),
            name: None,
            topic: None,
            voice_limit: Some(1),
        })
        .await
    {
        Res::Channel { channel } => assert_eq!(channel.voice_limit, Some(1)),
        other => panic!("{other:?}"),
    }
    alice
        .refused(
            Req::UpdateChannel {
                channel: lounge.clone(),
                name: None,
                topic: None,
                voice_limit: Some(1000),
            },
            Code::Invalid,
        )
        .await;
    let (b, _) = bob.join_voice(&lounge).await;
    next_voice(&mut watch).await;
    carol
        .refused(
            Req::JoinVoice {
                channel: lounge.clone(),
                muted: false,
                sound_off: false,
            },
            Code::Full,
        )
        .await;
    alice.join_voice(&lounge).await;
    next_voice(&mut watch).await;

    // Carol can't moderate; Alice turns Bob's microphone off.
    carol
        .refused(
            Req::MuteInVoice {
                community: id.clone(),
                identity: bob.id(),
                muted: true,
            },
            Code::NotAllowed,
        )
        .await;
    alice
        .ok(Req::MuteInVoice {
            community: id.clone(),
            identity: bob.id(),
            muted: true,
        })
        .await;
    assert!(matches!(
        next_voice(&mut watch).await,
        EventKind::VoiceUpdated { member, by: Some(by) } if member.muted_by_moderator && by == alice.id()
    ));
    bob.speak(1);
    alice.hears_nothing().await;

    // Moved to the den: the same seat, so the same number.
    alice
        .ok(Req::MoveInVoice {
            community: id.clone(),
            identity: bob.id(),
            channel: den.clone(),
        })
        .await;
    assert!(matches!(
        next_voice(&mut watch).await,
        EventKind::VoiceLeft { channel, by: Some(_), .. } if channel == lounge
    ));
    assert!(matches!(
        next_voice(&mut watch).await,
        EventKind::VoiceJoined { member, by: Some(_) } if member.channel == den && member.id == b.id
    ));

    // Taken out of voice; the microphone stays off when they come back.
    alice
        .ok(Req::DisconnectFromVoice {
            community: id.clone(),
            identity: bob.id(),
        })
        .await;
    assert!(matches!(
        next_voice(&mut watch).await,
        EventKind::VoiceLeft { identity, by: Some(_), .. } if identity == bob.id()
    ));
    let (back, _) = bob.join_voice(&den).await;
    assert!(back.muted_by_moderator);
    alice
        .refused(
            Req::DisconnectFromVoice {
                community: id.clone(),
                identity: carol.id(),
            },
            Code::NotFound,
        )
        .await;
}

// Roles and reports ----------------------------------------------------------------

#[tokio::test]
async fn a_hidden_channel_sends_nothing_to_those_who_cant_see_it() {
    let server = server().await;
    let alice = App::new(&server).await;
    let community = alices_community(&server, &alice).await;
    let id = community.summary.id.clone();
    let code = invite_code(&alice, &id, None).await;
    let bob = App::new(&server).await;
    join(&bob, &code).await;
    let general = general(&community);
    let lounge = match alice
        .ok(Req::CreateChannel {
            community: id.clone(),
            name: "Lounge".into(),
            kind: ChannelKind::Voice,
            category: None,
        })
        .await
    {
        Res::Channel { channel } => channel.id,
        other => panic!("{other:?}"),
    };
    let mut watch = bob.subscribe(0).await;

    // Alice hides both channels from everyone but herself (the owner).
    alice
        .ok(Req::SetOverride {
            place: lounge.clone(),
            who: OverrideTarget::Role {
                id: EVERYONE.into(),
            },
            allow: vec![],
            deny: vec![Permission::ViewChannel],
        })
        .await;
    alice
        .ok(Req::SetOverride {
            place: general.clone(),
            who: OverrideTarget::Role {
                id: EVERYONE.into(),
            },
            allow: vec![],
            deny: vec![Permission::ViewChannel],
        })
        .await;
    // To Bob it's as good as deleted.
    loop {
        match next_event(&mut watch).await.event {
            EventKind::ChannelDeleted { channel } if channel == general => break,
            EventKind::ChannelUpdated { channel } => {
                assert_ne!(channel.id, general, "not shown to Bob")
            }
            _ => {}
        }
    }
    let message = send(&alice, &general, LINK, "n1").await;
    alice
        .ok(Req::SetEmbed {
            message,
            embed: preview(),
        })
        .await;
    // Nor does he learn who's in the hidden voice channel, or talking there.
    let mut own = alice.subscribe(0).await;
    alice.join_voice(&lounge).await;
    alice.speak(1);
    assert_eq!(
        next_talking(&mut own).await,
        (lounge.clone(), vec![alice.id()])
    );
    // Reports only reach people who may see them, so a report is the next
    // thing Bob could see; Bob reporting Alice shows him nothing.
    alice
        .ok(Req::UpdateCommunity {
            community: id.clone(),
            name: Some("Book club 2".into()),
            description: None,
        })
        .await;
    match next_event(&mut watch).await.event {
        EventKind::CommunityUpdated { .. } => {}
        other => panic!("Bob saw {other:?}"),
    }
    bob.ok(Req::Report {
        community: id.clone(),
        message: None,
        identity: Some(alice.id()),
        reason: "Testing".into(),
    })
    .await;
    bob.refused(
        Req::Reports {
            community: id.clone(),
        },
        Code::NotAllowed,
    )
    .await;
    match alice.ok(Req::Reports { community: id }).await {
        Res::Reports { reports } => assert_eq!(reports.len(), 1),
        other => panic!("{other:?}"),
    }
    bob.close().await;
    alice.close().await;
}

impl App {
    /// Adds an emoji: the request frame, then the picture's bytes.
    async fn add_emoji(&self, community: &str, name: &str, mime: &str, bytes: &[u8]) -> Res {
        let (mut send, mut recv) = self.conn.open_bi().await.unwrap();
        let req = Req::AddEmoji {
            community: community.into(),
            name: name.into(),
            mime: mime.into(),
            size: bytes.len() as u64,
        };
        send.write_all(&encode_frame(&req).unwrap()).await.unwrap();
        // A refused emoji may stop reading before every byte is sent.
        let _ = send.write_all(bytes).await;
        let _ = send.finish();
        read(&mut recv).await
    }
}

#[tokio::test]
async fn search_finds_messages_only_in_channels_you_can_see() {
    let server = server().await;
    let alice = App::new(&server).await;
    let bob = App::new(&server).await;
    let community = alices_community(&server, &alice).await;
    let id = community.summary.id.clone();
    let channel = general(&community);
    join(&bob, &invite_code(&alice, &id, None).await).await;
    send(&alice, &channel, "Lunch on Friday", "s1").await;
    send(&alice, &channel, "Dinner on Friday", "s2").await;

    let query = |words: &str| selfchat_proto::community::SearchQuery {
        words: words.into(),
        limit: 10,
        ..Default::default()
    };
    match bob
        .ok(Req::Search {
            community: id.clone(),
            query: query("friday dinner"),
        })
        .await
    {
        Res::Messages { messages, more } => {
            assert!(!more);
            assert_eq!(messages.len(), 1);
            assert_eq!(messages[0].text, "Dinner on Friday");
        }
        other => panic!("{other:?}"),
    }
    bob.refused(
        Req::Search {
            community: id.clone(),
            query: query(""),
        },
        Code::Invalid,
    )
    .await;
    let carol = App::new(&server).await;
    carol
        .refused(
            Req::Search {
                community: id,
                query: query("friday"),
            },
            Code::NotFound,
        )
        .await;
}

#[tokio::test]
async fn community_emoji_are_added_shared_downloaded_and_removed() {
    let server = server().await;
    let alice = App::new(&server).await;
    let bob = App::new(&server).await;
    let community = alices_community(&server, &alice).await;
    let id = community.summary.id.clone();
    let joined = join(&bob, &invite_code(&alice, &id, None).await).await;
    let mut live = bob.subscribe(joined.latest).await;

    let picture: Vec<u8> = (0..5_000u32).map(|i| (i % 253) as u8).collect();
    // Bob isn't allowed; neither is a picture of the wrong kind or size.
    match bob.add_emoji(&id, "wave", "image/png", &picture).await {
        Res::Error { code, .. } => assert_eq!(code, Code::NotAllowed),
        other => panic!("{other:?}"),
    }
    for (name, mime, bytes) in [
        ("Bad", "image/png", picture.clone()),
        ("jpeg", "image/jpeg", picture.clone()),
        ("huge", "image/png", vec![0u8; 256 * 1024 + 1]),
    ] {
        match alice.add_emoji(&id, name, mime, &bytes).await {
            Res::Error { code, .. } => assert_eq!(code, Code::Invalid, "{name}"),
            other => panic!("{other:?}"),
        }
    }

    let wave = match alice.add_emoji(&id, "wave", "image/png", &picture).await {
        Res::Emoji { emoji } => emoji,
        other => panic!("{other:?}"),
    };
    match alice.add_emoji(&id, "wave", "image/png", &picture).await {
        Res::Error { code, .. } => assert_eq!(code, Code::Invalid, "name taken"),
        other => panic!("{other:?}"),
    }
    match next_event(&mut live).await.event {
        EventKind::EmojiChanged { emoji } => assert_eq!(emoji, vec![wave.clone()]),
        other => panic!("{other:?}"),
    }
    // A plain member sees it in the community and can download its picture.
    match bob
        .ok(Req::Community {
            community: id.clone(),
        })
        .await
    {
        Res::Community { community } => assert_eq!(community.emoji, vec![wave.clone()]),
        other => panic!("{other:?}"),
    }
    assert_eq!(bob.download(&wave.file).await, Ok(picture.clone()));
    assert_eq!(server.files_swept().await, 0, "the picture is kept");
    // Someone outside the community can't.
    let carol = App::new(&server).await;
    assert_eq!(carol.download(&wave.file).await, Err(Code::NotFound));

    bob.refused(
        Req::RenameEmoji {
            emoji: wave.id.clone(),
            name: "hello".into(),
        },
        Code::NotAllowed,
    )
    .await;
    match alice
        .ok(Req::RenameEmoji {
            emoji: wave.id.clone(),
            name: "hello".into(),
        })
        .await
    {
        Res::Emoji { emoji } => assert_eq!(emoji.name, "hello"),
        other => panic!("{other:?}"),
    }
    next_event(&mut live).await;
    bob.refused(
        Req::RemoveEmoji {
            emoji: wave.id.clone(),
        },
        Code::NotAllowed,
    )
    .await;
    alice
        .ok(Req::RemoveEmoji {
            emoji: wave.id.clone(),
        })
        .await;
    match next_event(&mut live).await.event {
        EventKind::EmojiChanged { emoji } => assert!(emoji.is_empty()),
        other => panic!("{other:?}"),
    }
    assert_eq!(bob.download(&wave.file).await, Err(Code::NotFound));
    assert!(match bob.ok(Req::Info).await {
        Res::Info { server } =>
            server.features.contains(&"emoji".to_string())
                && server.features.contains(&"search".to_string()),
        other => panic!("{other:?}"),
    },);
}

#[tokio::test]
async fn screens_and_games_stay_in_the_voice_channel() {
    use selfchat_proto::call::{VideoFrame, VideoTrack};
    use selfchat_proto::community_screen::{GameActivity, Presence, Screen};
    let server = server().await;
    let alice = App::new(&server).await;
    let community = alices_community(&server, &alice).await;
    let code = invite_code(&alice, &community.summary.id, None).await;
    let bob = App::new(&server).await;
    let carol = App::new(&server).await;
    join(&bob, &code).await;
    join(&carol, &code).await;
    let mut channels = Vec::new();
    for name in ["Games", "Lounge"] {
        let Res::Channel { channel } = alice
            .ok(Req::CreateChannel {
                community: community.summary.id.clone(),
                name: name.into(),
                kind: ChannelKind::Voice,
                category: None,
            })
            .await
        else {
            panic!()
        };
        channels.push(channel.id);
    }
    let (a, _) = alice.join_voice(&channels[0]).await;
    let (b, _) = bob.join_voice(&channels[0]).await;
    let (c, _) = carol.join_voice(&channels[1]).await;
    for (app, member) in [(&carol, &c), (&bob, &b), (&alice, &a)] {
        let p = Presence {
            seat: member.id,
            channel: member.channel.clone(),
            screen: member.id == a.id,
            game: (member.id == a.id).then(|| GameActivity {
                title: "Chess".into(),
                details: String::new(),
                join: "https://example.org/game".into(),
                started: 42,
            }),
        };
        app.conn.send_datagram(p.encode().unwrap().into()).unwrap();
        let echo = tokio::time::timeout(WAIT, app.conn.read_datagram())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(Presence::decode(&echo), Some(p));
    }
    let update = tokio::time::timeout(WAIT, bob.conn.read_datagram())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        Presence::decode(&update).unwrap().game.unwrap().title,
        "Chess"
    );
    let frame = VideoFrame {
        track: VideoTrack::Screen,
        keyframe: true,
        seq: 1,
        timestamp_us: 1,
        width: 640,
        height: 360,
        codec: "vp8".into(),
    }
    .encode(&[1, 2, 3])
    .unwrap();
    let bytes = Screen {
        seat: a.id,
        channel: &a.channel,
        frame: &frame,
    }
    .encode()
    .unwrap();
    let mut send = alice.conn.open_uni().await.unwrap();
    send.write_all(&bytes).await.unwrap();
    send.finish().unwrap();
    let mut recv = tokio::time::timeout(WAIT, bob.conn.accept_uni())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(recv.read_to_end(1024).await.unwrap(), bytes);

    let sound = selfchat_proto::community_screen::GameAudio {
        seat: a.id,
        channel: &a.channel,
        seq: 1,
        opus: &[1, 2],
    }
    .encode()
    .unwrap();
    alice.conn.send_datagram(sound.clone().into()).unwrap();
    let heard = tokio::time::timeout(WAIT, bob.conn.read_datagram())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(heard.as_ref(), sound);
    // A listener cannot send audio under the live person's seat.
    bob.conn.send_datagram(sound.into()).unwrap();
    alice.hears_nothing().await;

    // Bob's camera and the codecs he can play reach Alice, under his seat
    // only, and come back to him.
    use selfchat_proto::call::VideoCodec;
    use selfchat_proto::community_screen::{ChannelKeyframe, ChannelVideo};
    let video = |seat: u32, channel: &str, camera: bool| {
        let codecs = vec![VideoCodec::H264, VideoCodec::Av1];
        ChannelVideo {
            seat,
            channel,
            codecs,
            camera,
        }
        .encode()
        .unwrap()
    };
    let next = |app: &App| {
        let conn = app.conn.clone();
        async move {
            tokio::time::timeout(WAIT, conn.read_datagram())
                .await
                .unwrap()
                .unwrap()
        }
    };
    let camera = Screen {
        seat: b.id,
        channel: &b.channel,
        frame: &VideoFrame {
            track: VideoTrack::Camera,
            keyframe: true,
            seq: 1,
            timestamp_us: 1,
            width: 640,
            height: 360,
            codec: "vp8".into(),
        }
        .encode(&[4, 5])
        .unwrap(),
    }
    .encode()
    .unwrap();
    let show = |app: &App| {
        let (conn, frame) = (app.conn.clone(), camera.clone());
        async move {
            let mut send = conn.open_uni().await.unwrap();
            send.write_all(&frame).await.unwrap();
            send.finish().unwrap();
        }
    };
    let no_video = |app: &App| {
        let conn = app.conn.clone();
        async move {
            let quiet = Duration::from_millis(200);
            assert!(tokio::time::timeout(quiet, conn.accept_uni())
                .await
                .is_err());
        }
    };
    for wrong in [video(a.id, &b.channel, true), video(b.id, &c.channel, true)] {
        bob.conn.send_datagram(wrong.into()).unwrap();
    }
    alice.hears_nothing().await;
    // Not while his camera is off.
    show(&bob).await;
    no_video(&alice).await;
    let said = video(b.id, &b.channel, true);
    bob.conn.send_datagram(said.clone().into()).unwrap();
    assert_eq!(next(&alice).await.as_ref(), said);
    assert_eq!(next(&bob).await.as_ref(), said);
    // Nor to an app that never said it knows cameras.
    show(&bob).await;
    no_video(&alice).await;
    let knows = video(a.id, &a.channel, false);
    alice.conn.send_datagram(knows.clone().into()).unwrap();
    assert_eq!(next(&alice).await.as_ref(), knows);
    assert_eq!(next(&bob).await.as_ref(), knows);
    show(&bob).await;
    let mut recv = tokio::time::timeout(WAIT, alice.conn.accept_uni())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(recv.read_to_end(1024).await.unwrap(), camera);

    // Alice asks for a full picture: only Bob hears, and only as herself.
    let ask = |seat: u32| {
        ChannelKeyframe {
            seat,
            channel: &a.channel,
            of: b.id,
            track: VideoTrack::Camera,
        }
        .encode()
        .unwrap()
    };
    alice.conn.send_datagram(ask(c.id).into()).unwrap();
    bob.hears_nothing().await;
    alice.conn.send_datagram(ask(a.id).into()).unwrap();
    assert_eq!(next(&bob).await.as_ref(), ask(a.id));
    alice.hears_nothing().await;

    // A valid frame for another seat or for the wrong channel must be dropped.
    for (seat, channel) in [(b.id, &a.channel), (a.id, &c.channel)] {
        let packet = Screen {
            seat,
            channel,
            frame: &frame,
        }
        .encode()
        .unwrap();
        let mut send = alice.conn.open_uni().await.unwrap();
        send.write_all(&packet).await.unwrap();
        send.finish().unwrap();
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(200), bob.conn.accept_uni())
            .await
            .is_err()
    );
    carol.hears_nothing().await;
    assert!(
        tokio::time::timeout(Duration::from_millis(200), carol.conn.accept_uni())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn members_see_what_others_are_playing_until_they_disconnect() {
    use selfchat_proto::community_screen::GameActivity;
    let server = server().await;
    let alice = App::new(&server).await;
    let community = alices_community(&server, &alice).await;
    let id = community.summary.id.clone();
    let code = invite_code(&alice, &id, None).await;
    let bob = App::new(&server).await;
    join(&bob, &code).await;
    let stranger = App::new(&server).await;
    let mut live = alice.subscribe(0).await;

    let chess = GameActivity {
        title: "Chess".into(),
        details: String::new(),
        join: String::new(),
        started: 42,
    };
    let set = |game| Req::SetGame {
        community: id.clone(),
        game,
    };
    // Nobody from outside, and nothing that isn't a game.
    for (app, game) in [
        (&stranger, chess.clone()),
        (
            &bob,
            GameActivity {
                title: " ".into(),
                ..chess.clone()
            },
        ),
    ] {
        assert!(matches!(app.ask(set(Some(game))).await, Res::Error { .. }));
    }
    bob.ok(set(Some(chess.clone()))).await;
    let next = async |live: &mut RecvStream| loop {
        if let EventKind::Playing { identity, game } = next_event(live).await.event {
            return (identity, game);
        }
    };
    assert_eq!(next(&mut live).await, (bob.id(), Some(chess.clone())));
    let Res::Community { community } = alice
        .ok(Req::Community {
            community: id.clone(),
        })
        .await
    else {
        panic!()
    };
    assert_eq!(community.playing.len(), 1);
    assert_eq!(community.playing[0].game, chess);

    // Closing the app ends it.
    let who = bob.id();
    bob.conn.close(0u32.into(), b"");
    assert_eq!(next(&mut live).await, (who, None));
}

/// Members see the status someone chose, and never that someone Invisible
/// is here: not as they sign in, change their name, or join.
#[tokio::test]
async fn members_see_the_status_someone_chose() {
    use selfchat_proto::dm::{PresenceState::*, ShownStatus};
    let server = server().await;
    let alice = App::new(&server).await;
    let community = alices_community(&server, &alice).await;
    let id = community.summary.id.clone();
    let code = invite_code(&alice, &id, None).await;
    let mut live = alice.subscribe(0).await;
    let says = |state, phone| ShownStatus { state, phone };

    // Bob signs in Invisible, joins and shares his name.
    let bob = App::connect(
        &server,
        RecoveryWords::generate().identity(),
        DeviceKey::generate(),
    )
    .await;
    bob.ok(Req::Hello {
        cert: bob.cert.clone(),
        status: Some(says(Offline, false)),
    })
    .await;
    bob.ok(Req::Join { code }).await;
    bob.ok(Req::SetProfile {
        name: "Bob".into(),
        name_color: None,
    })
    .await;
    // Before he shows himself, nothing said he was here.
    bob.ok(Req::SetStatus {
        status: says(Away, true),
    })
    .await;
    loop {
        match read::<LiveEvent>(&mut live).await.event {
            EventKind::MemberJoined { member } | EventKind::MemberUpdated { member } => {
                assert!(!member.online, "{member:?}");
            }
            EventKind::Presence {
                identity,
                online,
                status,
            } if identity == bob.id() => {
                assert_eq!((online, status), (true, Some(says(Away, true))));
                break;
            }
            _ => {}
        }
    }
    let bob_now = async || match alice
        .ok(Req::Community {
            community: id.clone(),
        })
        .await
    {
        Res::Community { community } => {
            let m = community
                .members
                .into_iter()
                .find(|m| m.identity == bob.id())
                .unwrap();
            (m.online, m.status)
        }
        other => panic!("{other:?}"),
    };
    assert_eq!(bob_now().await, (true, Some(says(Away, true))));
    bob.ok(Req::SetStatus {
        status: says(Busy, false),
    })
    .await;
    assert_eq!(bob_now().await, (true, Some(says(Busy, false))));
    bob.ok(Req::SetStatus {
        status: says(Offline, false),
    })
    .await;
    assert_eq!(bob_now().await, (false, Some(ShownStatus::OFFLINE)));
    // Nobody who hasn't signed in can say one.
    let stranger = App::connect(
        &server,
        RecoveryWords::generate().identity(),
        DeviceKey::generate(),
    )
    .await;
    stranger
        .refused(
            Req::SetStatus {
                status: says(Online, false),
            },
            Code::SignInFirst,
        )
        .await;
}

/// Someone removed at the moment they join voice doesn't stay in it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn someone_removed_while_joining_voice_is_not_left_in_it() {
    let server = server().await;
    let alice = App::new(&server).await;
    let community = alices_community(&server, &alice).await.summary.id;
    let lounge = match alice
        .ok(Req::CreateChannel {
            community: community.clone(),
            name: "Lounge".into(),
            kind: ChannelKind::Voice,
            category: None,
        })
        .await
    {
        Res::Channel { channel } => channel.id,
        other => panic!("{other:?}"),
    };
    let code = invite_code(&alice, &community, None).await;
    for round in 0..12 {
        let bob = App::new(&server).await;
        join(&bob, &code).await;
        let joining = async {
            for _ in 0..20 {
                bob.ask(Req::JoinVoice {
                    channel: lounge.clone(),
                    muted: false,
                    sound_off: false,
                })
                .await;
            }
        };
        let remove = async {
            tokio::time::sleep(Duration::from_millis(round)).await;
            alice
                .ok(Req::Remove {
                    community: community.clone(),
                    identity: bob.id(),
                })
                .await
        };
        tokio::join!(joining, remove);
        let state = server.db.member_role(&community, &bob.id()).await;
        assert!(state.is_err(), "removed");
        match alice
            .ok(Req::Community {
                community: community.clone(),
            })
            .await
        {
            Res::Community { community } => {
                assert!(community.voice.is_empty(), "round {round}: still in voice")
            }
            other => panic!("{other:?}"),
        }
        bob.close().await;
    }
}

/// Apps ask for what came after the last number they saw, in all their
/// communities: a lower number must never appear after a higher one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn event_numbers_appear_in_order_across_communities() {
    let server = server().await;
    let alice = App::new(&server).await;
    let mut all = vec![];
    let mut sending = tokio::task::JoinSet::new();
    for _ in 0..6 {
        let state = alices_community(&server, &alice).await;
        all.push(state.summary.id.clone());
        let (db, channel, me) = (server.db.clone(), general(&state), alice.id());
        sending.spawn(async move {
            for i in 0..60 {
                db.send(&channel, &me, "hello", &format!("n{i}"), None, &[], &[])
                    .await
                    .unwrap();
            }
        });
    }
    // Reads as an app catching up does, always from the last it saw.
    let (mut last, mut seen) = (0, vec![]);
    loop {
        let finished = sending.try_join_next().is_none() && sending.is_empty();
        let page = server.db.events_after(last, &all, 1_000).await.unwrap();
        seen.extend(page.iter().map(|e| e.id));
        last = seen.last().copied().unwrap_or(0);
        if finished {
            break;
        }
    }
    let kept = server.db.events_after(0, &all, 10_000).await.unwrap();
    let kept: Vec<u64> = kept.iter().map(|e| e.id).collect();
    assert!(kept.len() >= 360);
    assert_eq!(seen, kept, "some were skipped");
}

// Pictures, bans, the moderator log, versions and deleting ---------------------------

impl App {
    /// Sets a community's picture or banner: the request, then its bytes.
    async fn set_picture(
        &self,
        community: &str,
        kind: PictureKind,
        mime: &str,
        bytes: &[u8],
    ) -> Res {
        let (mut send, mut recv) = self.conn.open_bi().await.unwrap();
        let req = Req::SetCommunityPicture {
            community: community.into(),
            kind,
            mime: mime.into(),
            size: bytes.len() as u64,
        };
        send.write_all(&encode_frame(&req).unwrap()).await.unwrap();
        // A refused picture may stop reading before every byte is sent.
        let _ = send.write_all(bytes).await;
        let _ = send.finish();
        read(&mut recv).await
    }

    async fn log(&self, community: &str, before: Option<u64>, limit: u32) -> (Vec<LogEntry>, bool) {
        match self
            .ok(Req::ModeratorLog {
                community: community.into(),
                before,
                limit,
            })
            .await
        {
            Res::ModeratorLog { entries, more } => (entries, more),
            other => panic!("{other:?}"),
        }
    }

    /// The server's version, as this person is told it.
    async fn version(&self) -> String {
        match self.ok(Req::Info).await {
            Res::Info { server } => server.version,
            other => panic!("{other:?}"),
        }
    }

    async fn named(&self, name: &str) {
        self.ok(Req::SetProfile {
            name: name.into(),
            name_color: None,
        })
        .await;
    }

    /// Makes a role and returns its id.
    async fn role(&self, community: &str, name: &str, permissions: &[Permission]) -> String {
        match self
            .ok(Req::CreateRole {
                community: community.into(),
                name: name.into(),
                color: None,
                permissions: permissions.to_vec(),
            })
            .await
        {
            Res::Role { role } => role.id,
            other => panic!("{other:?}"),
        }
    }

    async fn give(&self, community: &str, who: &App, roles: &[&str]) {
        self.ok(Req::SetMemberRoles {
            community: community.into(),
            identity: who.id(),
            roles: roles.iter().map(|r| r.to_string()).collect(),
        })
        .await;
    }
}

#[tokio::test]
async fn a_community_has_a_picture_and_a_banner() {
    let server = server().await;
    let alice = App::new(&server).await;
    let id = alices_community(&server, &alice).await.summary.id;
    let bob = App::new(&server).await;
    let joined = join(&bob, &invite_code(&alice, &id, None).await).await;
    assert_eq!(
        (joined.summary.picture, joined.summary.banner),
        (None, None)
    );
    let mut live = bob.subscribe(joined.latest).await;

    let picture = vec![7u8; 5000];
    for (app, mime, bytes, code) in [
        (&bob, "image/png", picture.clone(), Code::NotAllowed),
        (&alice, "image/gif", picture.clone(), Code::Invalid),
        (&alice, "image/svg+xml", picture.clone(), Code::Invalid),
        (&alice, "image/png", vec![], Code::Invalid),
        (&alice, "image/png", vec![1; 1024 * 1024 + 1], Code::Invalid),
    ] {
        match app
            .set_picture(&id, PictureKind::Picture, mime, &bytes)
            .await
        {
            Res::Error { code: got, .. } => assert_eq!(got, code, "{mime}"),
            other => panic!("{other:?}"),
        }
    }

    let set = alice
        .set_picture(&id, PictureKind::Picture, "image/png", &picture)
        .await;
    assert_eq!(set, Res::Ok);
    let first = match next_event(&mut live).await.event {
        EventKind::CommunityUpdated { summary } => {
            assert_eq!(summary.banner, None);
            summary.picture.unwrap()
        }
        other => panic!("{other:?}"),
    };
    assert_eq!(bob.download(&first).await, Ok(picture.clone()));
    assert_eq!(server.files_swept().await, 0, "the picture is kept");
    let carol = App::new(&server).await;
    assert_eq!(carol.download(&first).await, Err(Code::NotFound));

    // A banner is apart from the picture, and a new picture replaces it.
    let wide = vec![9u8; 2 * 1024 * 1024];
    let set = alice
        .set_picture(&id, PictureKind::Banner, "image/webp", &wide)
        .await;
    assert_eq!(set, Res::Ok);
    next_event(&mut live).await;
    let set = alice
        .set_picture(&id, PictureKind::Picture, "image/jpeg", &[1, 2, 3])
        .await;
    assert_eq!(set, Res::Ok);
    let now = match next_event(&mut live).await.event {
        EventKind::CommunityUpdated { summary } => summary,
        other => panic!("{other:?}"),
    };
    assert_ne!(now.picture.as_ref(), Some(&first));
    assert_eq!(bob.download(&first).await, Err(Code::NotFound));
    assert!(!server.files.has(&first), "the old one's bytes are gone");
    assert_eq!(bob.download(now.banner.as_ref().unwrap()).await, Ok(wide));

    // Someone invited sees that it has one before joining.
    let code = invite_code(&alice, &id, None).await;
    match carol.ok(Req::PreviewInvite { code }).await {
        Res::Invite { preview } => assert_eq!(preview.community.picture, now.picture),
        other => panic!("{other:?}"),
    }

    let remove = Req::RemoveCommunityPicture {
        community: id.clone(),
        kind: PictureKind::Banner,
    };
    bob.refused(remove.clone(), Code::NotAllowed).await;
    alice.ok(remove.clone()).await;
    match next_event(&mut live).await.event {
        EventKind::CommunityUpdated { summary } => {
            assert_eq!((summary.picture, summary.banner), (now.picture, None))
        }
        other => panic!("{other:?}"),
    }
    alice.ok(remove).await;
    assert!(!server.files.has(now.banner.as_ref().unwrap()));
}

#[tokio::test]
async fn bans_say_who_and_when_and_moderators_see_what_was_done() {
    let server = server().await;
    let alice = App::new(&server).await;
    let community = alices_community(&server, &alice).await;
    let (id, channel) = (community.summary.id.clone(), general(&community));
    let (bob, carol, dave) = (
        App::new(&server).await,
        App::new(&server).await,
        App::new(&server).await,
    );
    for (app, name) in [(&alice, "Alice"), (&bob, "Bob"), (&carol, "Carol")] {
        app.named(name).await;
    }
    let code = invite_code(&alice, &id, None).await;
    for app in [&bob, &carol, &dave] {
        join(app, &code).await;
    }
    alice.give(&id, &bob, &["moderators"]).await;
    // A channel moderators can't see.
    let hidden = match alice
        .ok(Req::CreateChannel {
            community: id.clone(),
            name: "secret".into(),
            kind: ChannelKind::Text,
            category: None,
        })
        .await
    {
        Res::Channel { channel } => channel.id,
        other => panic!("{other:?}"),
    };
    alice
        .ok(Req::SetOverride {
            place: hidden.clone(),
            who: OverrideTarget::Role {
                id: EVERYONE.into(),
            },
            allow: vec![],
            deny: vec![Permission::ViewChannel],
        })
        .await;
    alice
        .ok(Req::SetOverride {
            place: hidden.clone(),
            who: OverrideTarget::Member {
                identity: carol.id(),
            },
            allow: vec![Permission::ViewChannel, Permission::SendMessages],
            deny: vec![],
        })
        .await;

    // Your own message isn't a moderator's doing.
    let own = send(&bob, &channel, "Oops", "n0").await;
    bob.ok(Req::Delete { message: own }).await;
    let said = send(&carol, &channel, "Something rude", "n1").await;
    bob.ok(Req::Delete { message: said }).await;
    let said = send(&carol, &hidden, "Something else", "n2").await;
    alice.ok(Req::Delete { message: said }).await;
    bob.ok(Req::Remove {
        community: id.clone(),
        identity: dave.id(),
    })
    .await;
    let ban = Req::Ban {
        community: id.clone(),
        identity: carol.id(),
    };
    bob.ok(ban.clone()).await;
    // Again changes nothing: still Bob's ban, written down once.
    alice.ok(ban).await;

    let bans = Req::Bans {
        community: id.clone(),
    };
    carol.refused(bans.clone(), Code::NotFound).await;
    match bob.ok(bans.clone()).await {
        Res::Bans { bans } => {
            assert_eq!(bans.len(), 1);
            let ban = &bans[0];
            assert_eq!((&ban.identity, ban.name.as_str()), (&carol.id(), "Carol"));
            assert_eq!(
                (ban.by.as_ref(), ban.by_name.as_str()),
                (Some(&bob.id()), "Bob")
            );
            assert!(
                ban.at > 1_600_000_000 && ban.at < 100_000_000_000,
                "seconds"
            );
        }
        other => panic!("{other:?}"),
    }
    alice
        .ok(Req::Unban {
            community: id.clone(),
            identity: carol.id(),
        })
        .await;
    assert_eq!(bob.ok(bans).await, Res::Bans { bans: vec![] });
    join(&carol, &code).await;

    let (entries, more) = bob.log(&id, None, 50).await;
    assert!(!more);
    let deleted = |entry: &LogEntry| match &entry.action {
        ModeratorAction::MessageDeleted { name, channel, .. } => (name.clone(), channel.clone()),
        other => panic!("{other:?}"),
    };
    let who: Vec<(&str, &str)> = entries
        .iter()
        .map(|e| {
            let what = match &e.action {
                ModeratorAction::MemberUnbanned { .. } => "unbanned",
                ModeratorAction::MemberBanned { .. } => "banned",
                ModeratorAction::MemberRemoved { .. } => "removed",
                ModeratorAction::MessageDeleted { .. } => "deleted",
                ModeratorAction::RolesGiven { .. } => "roles",
                _ => "other",
            };
            (e.by_name.as_str(), what)
        })
        .collect();
    assert_eq!(
        who,
        [
            ("Alice", "unbanned"),
            ("Bob", "banned"),
            ("Bob", "removed"),
            ("Alice", "deleted"),
            ("Bob", "deleted"),
            ("Alice", "roles"),
        ],
        "newest first"
    );
    assert_eq!(deleted(&entries[3]), ("Carol".into(), None), "hidden");
    assert_eq!(deleted(&entries[4]), ("Carol".into(), Some(channel)));
    assert_eq!(
        deleted(&alice.log(&id, None, 50).await.0[3]).1,
        Some(hidden)
    );
    match &entries[5].action {
        ModeratorAction::RolesGiven {
            identity, added, ..
        } => {
            assert_eq!(identity, &bob.id());
            assert_eq!(added, &["Moderators"]);
        }
        other => panic!("{other:?}"),
    }
    let written = serde_json::to_string(&entries).unwrap();
    assert!(!written.contains("rude"), "never what was said");

    // A page at a time.
    let (first, more) = bob.log(&id, None, 4).await;
    assert!(more);
    let (rest, more) = bob.log(&id, Some(first[3].id), 4).await;
    assert!(!more);
    assert_eq!([first, rest].concat(), entries);
    carol
        .refused(
            Req::ModeratorLog {
                community: id.clone(),
                before: None,
                limit: 10,
            },
            Code::NotAllowed,
        )
        .await;
}

#[tokio::test]
async fn roles_changed_are_written_down_and_can_have_a_colour_of_their_own() {
    let server = server().await;
    let alice = App::new(&server).await;
    let id = alices_community(&server, &alice).await.summary.id;
    let role = alice.role(&id, "Artists", &[]).await;
    let update = |name: Option<&str>, color: Option<&str>| Req::UpdateRole {
        community: id.clone(),
        role: role.clone(),
        name: name.map(String::from),
        color: color.map(String::from),
        listed: None,
        permissions: None,
    };
    match alice.ok(update(None, Some("#12AB9f"))).await {
        Res::Role { role } => assert_eq!(role.color.as_deref(), Some("#12ab9f")),
        other => panic!("{other:?}"),
    }
    alice
        .refused(update(None, Some("#12ab9")), Code::Invalid)
        .await;
    // Nothing changed, so there's nothing to write down.
    alice.ok(update(Some("Artists"), Some("#12ab9f"))).await;
    alice.ok(update(Some("Painters"), Some("sky"))).await;
    alice
        .ok(Req::DeleteRole {
            community: id.clone(),
            role: role.clone(),
        })
        .await;
    let actions: Vec<ModeratorAction> = alice
        .log(&id, None, 50)
        .await
        .0
        .into_iter()
        .map(|e| e.action)
        .collect();
    assert_eq!(
        actions,
        [
            ModeratorAction::RoleDeleted {
                role: "Painters".into()
            },
            ModeratorAction::RoleChanged {
                role: "Painters".into()
            },
            ModeratorAction::RoleChanged {
                role: "Artists".into()
            },
            ModeratorAction::RoleCreated {
                role: "Artists".into()
            },
        ]
    );
}

#[tokio::test]
async fn only_people_allowed_to_see_the_servers_version_get_it() {
    let server = server().await;
    let alice = App::new(&server).await;
    assert_eq!(alice.version().await, "", "not in any community yet");
    let id = alices_community(&server, &alice).await.summary.id;
    let version = env!("CARGO_PKG_VERSION");
    assert_eq!(alice.version().await, version);

    let bob = App::new(&server).await;
    join(&bob, &invite_code(&alice, &id, None).await).await;
    assert_eq!(bob.version().await, "", "a member");
    alice.give(&id, &bob, &["moderators"]).await;
    assert_eq!(bob.version().await, "", "a moderator");
    let keepers = alice
        .role(&id, "Keepers", &[Permission::SeeServerVersion])
        .await;
    alice.give(&id, &bob, &[&keepers]).await;
    assert_eq!(bob.version().await, version, "given it");
    alice.give(&id, &bob, &[]).await;
    assert_eq!(bob.version().await, "", "taken away");
    let managers = alice
        .role(&id, "Managers", &[Permission::ManageCommunity])
        .await;
    alice.give(&id, &bob, &[&managers]).await;
    assert_eq!(bob.version().await, version, "may do everything");

    // The same when signing in, and nothing before it.
    let again = App::connect(
        &server,
        RecoveryWords::generate().identity(),
        DeviceKey::generate(),
    )
    .await;
    assert_eq!(again.version().await, "");
    let hello = Req::Hello {
        cert: alice.cert.clone(),
        status: None,
    };
    match alice.ok(hello).await {
        Res::Welcome { server, .. } => assert_eq!(server.version, version),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn an_owner_deletes_a_community_for_everyone() {
    let server = server().await;
    let alice = App::new(&server).await;
    let doomed = alices_community(&server, &alice).await;
    let kept = alices_community(&server, &alice).await;
    let (id, channel) = (doomed.summary.id.clone(), general(&doomed));
    let bob = App::new(&server).await;
    let code = invite_code(&alice, &id, None).await;
    join(&bob, &code).await;
    join(&bob, &invite_code(&alice, &kept.summary.id, None).await).await;
    alice.give(&id, &bob, &["moderators"]).await;

    let file = match bob.upload(&channel, "notes.png", b"hello").await {
        Res::Uploaded { file } => file.id,
        other => panic!("{other:?}"),
    };
    bob.ok(Req::Send {
        channel: channel.clone(),
        text: "Read this".into(),
        nonce: "n1".into(),
        reply_to: None,
        files: vec![file.clone()],
        mentions: vec![],
    })
    .await;
    alice
        .set_picture(&id, PictureKind::Picture, "image/png", &[1, 2, 3])
        .await;
    let picture = match bob
        .ok(Req::Community {
            community: id.clone(),
        })
        .await
    {
        Res::Community { community } => community.summary.picture.unwrap(),
        other => panic!("{other:?}"),
    };
    assert!(server.files.has(&file) && server.files.has(&picture));
    let latest = server.db.latest_event().await.unwrap();
    let mut live = bob.subscribe(latest).await;

    let delete = Req::DeleteCommunity {
        community: id.clone(),
    };
    bob.refused(delete.clone(), Code::NotAllowed).await;
    alice.ok(delete.clone()).await;

    let event = next_event(&mut live).await;
    assert_eq!(
        (event.community.as_str(), event.event),
        (id.as_str(), EventKind::CommunityDeleted)
    );
    // For apps from before communities could be deleted.
    assert!(
        matches!(next_event(&mut live).await.event, EventKind::MemberLeft { identity } if identity == bob.id())
    );
    // The other community carries on, on the same stream.
    send(&alice, &general(&kept), "Still here", "n2").await;
    let event = next_event(&mut live).await;
    assert_eq!(event.community, kept.summary.id);
    assert!(event.id > latest, "numbers never go back");

    for req in [
        Req::Community {
            community: id.clone(),
        },
        Req::Messages {
            channel: channel.clone(),
            before: None,
            limit: 10,
        },
        Req::Join { code },
        delete,
    ] {
        alice.refused(req, Code::NotFound).await;
    }
    for app in [&alice, &bob] {
        match app.ok(Req::MyCommunities).await {
            Res::Communities { communities } => {
                let ids: Vec<&str> = communities.iter().map(|c| c.id.as_str()).collect();
                assert_eq!(ids, [kept.summary.id.as_str()]);
            }
            other => panic!("{other:?}"),
        }
    }
    assert!(!server.files.has(&file) && !server.files.has(&picture));
    assert_eq!(server.files_swept().await, 0, "nothing was left behind");
    let left = server
        .db
        .events_after(0, std::slice::from_ref(&id), 100)
        .await
        .unwrap();
    assert_eq!(left.len(), 1, "only that it was deleted: {left:?}");
}

const LINK: &str = "https://example.org/book";

fn preview() -> Embed {
    Embed {
        url: LINK.into(),
        title: Some("  A book  ".into()),
        description: Some(" ".into()),
        site: None,
        image: Some("data:image/png;base64,aGk=".into()),
        is_image: true,
        video: None,
    }
}

#[tokio::test]
async fn link_previews_need_the_author_and_channel_permissions() {
    let server = server().await;
    let alice = App::new(&server).await;
    let bob = App::new(&server).await;
    let community = alices_community(&server, &alice).await;
    let channel = general(&community);
    join(
        &bob,
        &invite_code(&alice, &community.summary.id, None).await,
    )
    .await;
    let Res::Info { server: info } = bob.ok(Req::Info).await else {
        panic!()
    };
    assert!(info
        .features
        .iter()
        .any(|feature| feature == "linkPreviews"));
    let message = send(&bob, &channel, LINK, "book").await;
    let set = |embed| Req::SetEmbed {
        message: message.clone(),
        embed,
    };
    alice.refused(set(preview()), Code::NotAllowed).await;
    bob.refused(
        set(Embed {
            image: Some("bad".into()),
            ..preview()
        }),
        Code::Invalid,
    )
    .await;
    bob.refused(
        set(Embed {
            url: "https://example.org/other".into(),
            ..preview()
        }),
        Code::Invalid,
    )
    .await;
    let deny = |permission| Req::SetOverride {
        place: channel.clone(),
        who: OverrideTarget::Role {
            id: EVERYONE.into(),
        },
        allow: vec![],
        deny: vec![permission],
    };
    alice.ok(deny(Permission::AttachFiles)).await;
    bob.refused(set(preview()), Code::NotAllowed).await;
    bob.refused(
        set(Embed {
            video: Some("youtube:abcdef".into()),
            ..preview().without_media()
        }),
        Code::NotAllowed,
    )
    .await;
    bob.ok(set(preview().without_media())).await;
    alice.ok(deny(Permission::SendMessages)).await;
    bob.refused(set(preview().without_media()), Code::NotAllowed)
        .await;
    alice.ok(deny(Permission::ViewChannel)).await;
    let hidden = bob.ask(set(preview())).await;
    let missing = bob
        .ask(Req::SetEmbed {
            message: "missing".into(),
            embed: preview(),
        })
        .await;
    assert!(matches!(
        hidden,
        Res::Error {
            code: Code::NotFound,
            ..
        }
    ));
    assert_eq!(hidden, missing);
    // One send and eight attempts above used the same allowance.
    for _ in 9..120 {
        bob.refused(set(preview()), Code::NotFound).await;
    }
    bob.refused(set(preview()), Code::TooMany).await;
}

#[tokio::test]
async fn link_previews_arrive_live_and_on_catch_up_and_go_away_with_the_message() {
    let server = server().await;
    let alice = App::new(&server).await;
    let bob = App::new(&server).await;
    let community = alices_community(&server, &alice).await;
    let channel = general(&community);
    let id = community.summary.id;
    join(&bob, &invite_code(&alice, &id, None).await).await;
    let message = send(&bob, &channel, LINK, "book").await;
    let after = server.db.latest_event().await.unwrap();
    let mut live = alice.subscribe(after).await;
    let set = || Req::SetEmbed {
        message: message.clone(),
        embed: preview(),
    };
    assert!(matches!(bob.ok(set()).await, Res::Ok));
    let event = next_event(&mut live).await;
    assert_eq!(
        event.event,
        EventKind::MessagePreview {
            channel: channel.clone(),
            message: message.clone(),
            embed: preview().cleaned(),
        }
    );
    assert_eq!(next_event(&mut alice.subscribe(after).await).await, event);
    let edit = |text: &str| Req::Edit {
        message: message.clone(),
        text: text.into(),
    };
    bob.ok(edit(&format!("Read {LINK}"))).await;
    assert!(
        matches!(next_event(&mut live).await.event, EventKind::MessageEdited {message} if message.embed == Some(preview().cleaned()))
    );
    bob.ok(edit("Gone")).await;
    assert!(
        matches!(next_event(&mut live).await.event, EventKind::MessageEdited {message} if message.embed.is_none())
    );
    assert!(server
        .db
        .messages(&channel, &alice.id(), None, 1)
        .await
        .unwrap()
        .0[0]
        .embed
        .is_none());
    bob.refused(set(), Code::Invalid).await;
    bob.ok(edit(LINK)).await;
    bob.ok(set()).await;
    alice
        .ok(Req::Pin {
            message: message.clone(),
            on: true,
        })
        .await;
    alice
        .ok(Req::Report {
            community: id.clone(),
            message: Some(message.clone()),
            identity: None,
            reason: "Check".into(),
        })
        .await;
    alice
        .ok(Req::Delete {
            message: message.clone(),
        })
        .await;
    bob.refused(set(), Code::NotFound).await;
    let mut replay = alice.subscribe(after).await;
    loop {
        let event = next_event(&mut replay).await.event;
        assert!(!serde_json::to_string(&event)
            .unwrap()
            .contains("data:image"));
        assert!(!matches!(event, EventKind::MessagePreview { .. }));
        if matches!(event, EventKind::MessageDeleted { .. }) {
            break;
        }
    }
    let reports = alice
        .ok(Req::Reports {
            community: id.clone(),
        })
        .await;
    let log = alice.log(&id, None, 10).await;
    assert!(!serde_json::to_string(&(reports, log))
        .unwrap()
        .contains("data:image"));
}

#[tokio::test]
async fn large_link_previews_page_without_gaps_and_pins_keep_the_words() {
    let server = server().await;
    let alice = App::new(&server).await;
    let community = alices_community(&server, &alice).await;
    let channel = general(&community);
    let embed = Embed {
        image: Some(format!("data:image/png;base64,{}", "a".repeat(200_000))),
        ..preview()
    };
    let mut expected = vec![];
    for i in 0..8 {
        let message = send(&alice, &channel, LINK, &format!("n{i}")).await;
        alice
            .ok(Req::SetEmbed {
                message: message.clone(),
                embed: embed.clone(),
            })
            .await;
        alice
            .ok(Req::Pin {
                message: message.clone(),
                on: true,
            })
            .await;
        expected.push(message);
    }
    expected.reverse();
    for search in [false, true] {
        let mut seen = vec![];
        loop {
            let cursor = seen.last().cloned();
            let req = if search {
                Req::Search {
                    community: community.summary.id.clone(),
                    query: SearchQuery {
                        words: "book".into(),
                        older_than: cursor,
                        limit: 100,
                        ..Default::default()
                    },
                }
            } else {
                Req::Messages {
                    channel: channel.clone(),
                    before: cursor,
                    limit: 100,
                }
            };
            let answer = alice.ok(req).await;
            assert!(serde_json::to_vec(&answer).unwrap().len() <= limits::PAGE_BYTES);
            let Res::Messages { messages, more } = answer else {
                panic!()
            };
            assert!(!messages.is_empty());
            for m in messages {
                assert!(m.embed.unwrap().image == embed.image);
                seen.push(m.id);
            }
            assert!(seen.len() <= expected.len());
            if !more {
                break;
            }
        }
        assert_eq!(seen, expected);
    }
    let pins = alice.ok(Req::Pins { channel }).await;
    assert!(serde_json::to_vec(&pins).unwrap().len() <= limits::PAGE_BYTES);
    let Res::Messages {
        messages,
        more: false,
    } = pins
    else {
        panic!()
    };
    assert_eq!(messages.len(), expected.len());
    for (i, message) in messages.into_iter().enumerate() {
        let preview = message.embed.unwrap();
        assert_eq!(preview.title.as_deref(), Some("A book"));
        assert_eq!(preview.shows_media(), i < 3);
    }
}

#[tokio::test]
async fn device_removals_must_all_be_signed_by_the_member() {
    let server = server().await;
    let words = RecoveryWords::generate();
    let alice = App::connect(&server, words.identity(), DeviceKey::generate()).await;
    let bob = App::new(&server).await;
    let phone = App::connect(&server, words.identity(), DeviceKey::generate()).await;
    let valid = DeviceRemoval::sign(&alice.identity, &phone.cert.device, 1);
    let remove = |removals| Req::RemoveDevices { removals };
    alice
        .refused(remove(vec![valid.clone()]), Code::SignInFirst)
        .await;
    alice.sign_in().await;
    alice
        .refused(remove(vec![valid.clone()]), Code::NotAllowed)
        .await;
    alices_community(&server, &alice).await;
    let other = DeviceRemoval::sign(&bob.identity, &phone.cert.device, 1);
    let forged = DeviceRemoval {
        identity: alice.id(),
        ..other.clone()
    };
    let future = DeviceRemoval::sign(&alice.identity, &phone.cert.device, i64::MAX);
    for bad in [other, forged, future] {
        alice
            .refused(remove(vec![valid.clone(), bad]), Code::Invalid)
            .await;
    }
    alice
        .refused(remove(vec![valid; MAX_DEVICE_REMOVALS + 1]), Code::Invalid)
        .await;
    // None of the refused batches kept even the first, valid removal.
    phone.sign_in().await;
}

#[tokio::test]
async fn removing_a_device_ends_voice_and_subscriptions_and_survives_a_restart() {
    let server = server().await;
    let words = RecoveryWords::generate();
    let alice = App::connect(&server, words.identity(), DeviceKey::generate()).await;
    alice.sign_in().await;
    let Res::Info { server: info } = alice.ok(Req::Info).await else {
        panic!()
    };
    assert!(info
        .features
        .iter()
        .any(|feature| feature == "deviceRemovals"));
    let community = alices_community(&server, &alice).await;
    let Res::Channel { channel } = alice
        .ok(Req::CreateChannel {
            community: community.summary.id,
            name: "Lounge".into(),
            kind: ChannelKind::Voice,
            category: None,
        })
        .await
    else {
        panic!()
    };
    let key = DeviceKey::generate();
    let phone = App::connect(
        &server,
        words.identity(),
        DeviceKey::from_bytes(&key.to_bytes()),
    )
    .await;
    phone.sign_in().await;
    phone.join_voice(&channel.id).await;
    let after = server.db.latest_event().await.unwrap();
    let mut watch = alice.subscribe(after).await;
    let mut subscription = phone.subscribe(after).await;
    let remove = |at| DeviceRemoval::sign(&alice.identity, &key.public().encode(), at);
    let req = || Req::RemoveDevices {
        removals: vec![remove(5), remove(1)],
    };
    assert!(matches!(alice.ok(req()).await, Res::Ok));
    tokio::time::timeout(WAIT, phone.conn.closed())
        .await
        .expect("phone disconnected");
    assert!(tokio::time::timeout(WAIT, subscription.read_to_end(4096))
        .await
        .unwrap()
        .is_err());
    assert!(
        matches!(next_voice(&mut watch).await, EventKind::VoiceLeft {identity, ..} if identity == alice.id())
    );
    alice.ok(req()).await;
    alice
        .ok(Req::RemoveDevices {
            removals: vec![remove(2)],
        })
        .await;
    let repeat = req();
    phone.close().await;
    alice.close().await;

    let server = server.restart().await;
    let old = words.identity().certify(&key, 5);
    let newer = words.identity().certify(&key, 6);
    let phone = App::connect(&server, words.identity(), key).await;
    phone
        .refused(
            Req::Hello {
                cert: old.clone(),
                status: None,
            },
            Code::BadCert,
        )
        .await;
    assert!(matches!(
        phone
            .ok(Req::Hello {
                cert: newer,
                status: None
            })
            .await,
        Res::Welcome { .. }
    ));
    phone
        .refused(
            Req::Hello {
                cert: old,
                status: None,
            },
            Code::BadCert,
        )
        .await;
    phone.ok(repeat).await;
    phone.ok(Req::MyCommunities).await;
}

#[tokio::test]
async fn a_sign_in_racing_a_device_removal_cannot_stay_connected() {
    let server = server().await;
    let words = RecoveryWords::generate();
    let alice = App::connect(&server, words.identity(), DeviceKey::generate()).await;
    alice.sign_in().await;
    alices_community(&server, &alice).await;
    let phone = App::connect(&server, words.identity(), DeviceKey::generate()).await;
    let removal = DeviceRemoval::sign(&alice.identity, &phone.cert.device, 1);
    let (mut send, mut recv) = phone.conn.open_bi().await.unwrap();
    let hello = encode_frame(&Req::Hello {
        cert: phone.cert.clone(),
        status: None,
    })
    .unwrap();
    let (_, result) = tokio::join!(
        alice.ok(Req::RemoveDevices {
            removals: vec![removal]
        }),
        async {
            send.write_all(&hello).await.ok()?;
            send.finish().ok()?;
            recv.read_to_end(4096).await.ok()
        }
    );
    // The removal won, or it found the newly registered connection and closed it.
    if let Some(bytes) = result {
        let answer: Res = decode_frame_body(&bytes[4..]).unwrap();
        if matches!(
            answer,
            Res::Error {
                code: Code::BadCert,
                ..
            }
        ) {
            return;
        }
        assert!(matches!(answer, Res::Welcome { .. }));
    }
    tokio::time::timeout(WAIT, phone.conn.closed())
        .await
        .expect("phone disconnected");
}
