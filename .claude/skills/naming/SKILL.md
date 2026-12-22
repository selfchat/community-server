---
name: naming
description: The one word selfchat uses for each thing, in every selfchat repository - app text, docs, code, command output, logs, issues, pull requests and release notes. Use before naming or describing anything - a setting, a screen, a type, a function, a command, an env var, a doc - and when a word in the project looks inconsistent (mailbox, mailbox server, personal node, built-in mailbox, friend code, device code, pairing link, setup command, direct chat, group, community, channel, category, relay, status, presence, username, account, identity).
---

# Naming standard

Every idea in selfchat has **one** word. Use it everywhere, in every
repository: app screens, docs, READMEs, code (types, functions, files,
crates, tables, commands, env vars), comments, command output, logs,
issues, pull requests, commits, branch names and release notes.

Keep this file the same in every selfchat repository (selfchat/client,
selfchat/proto, selfchat/mailbox-server, selfchat/community-server, selfchat/gif-relay).
To add or change a word, change it here in all of them, alongside the
code that needs it.

## Rules

1. **One idea, one word.** If the table below has a word for it, use that
   word and nothing in the "Never" column. Don't add a synonym "for
   variety".
2. **The same word for people and for code.** A type, a function or a
   doc heading uses the same word as the screen: a mailbox server is
   `MailboxServer` / `mailbox_server`, not `node`.
3. **Old names stay only where changing them would break something:**
   wire formats (connection protocol names, JSON tags, database columns,
   env var values that existing installs use). They're listed under
   [Old names](#old-names-kept-for-compatibility). When you touch code
   around one, rename everything except the wire name, and accept both
   names wherever input is read (an env value, a CLI command).
4. **Something new needs a word here first.** If nothing below fits, add
   a row in both repositories before naming it in code or on screen.
5. **Plain words.** No product names (see AGENTS.md), no jargon on screen:
   "inbox", "ALPN", "MLS", "iroh", "node" and "DHT" never appear in the
   app. Docs for people running servers may use them, explained once.

## Names of things we ship

| Write | Means | Never |
|---|---|---|
| **selfchat** | The project and the app. Always lower case, even starting a sentence ("selfchat updates itself"). | Selfchat, SelfChat, self chat |
| **the app** | selfchat on a computer or phone. Its repository is selfchat/client; that's a repository name only. | the client, the desktop client |
| **selfchat-server** | The mailbox server program: one binary and one Docker image (`ghcr.io/selfchat/server`), from selfchat/mailbox-server. | the node, the backend, the daemon |
| **selfchat-community** | The community server program: its own binary and Docker image (`ghcr.io/selfchat/community`), from selfchat/community-server. Run it beside a mailbox server for both. | community mode, the community backend |
| **selfchat 0.2.1**, **selfchat-server 0.13.0** | Versions: the name, a space, the number. Tags are `v0.2.1` and `v0.13.0`, with downloads on each repository's own releases page. | v0.2.1 in prose, server 0.13 |

## People and accounts

| Write | Means | Code | Never |
|---|---|---|---|
| **account** | You on selfchat: your identity, friends and chats, on all your devices. | `identity` (the key), `Profile` (your details) | profile (for the whole account), user |
| **username** | The name friends see for you. Anyone can pick any username; it isn't unique. | `name` on `Profile` and `Contact` (old) → `username` in new code | name (on its own), display name, nickname, handle |
| **picture** | Your profile picture. | `avatar` | avatar (on screen), photo, icon |
| **name colour** | The colour friends see your username in, picked in Settings › Profile and sent with your profile. Each app makes it readable on its own theme. | `name_color`, `nameColor` (wire) | username colour, display colour, role colour (that's a community's) |
| **My messages colour** | A colour for your own messages in chats, on this device only (Settings › Appearance). | `my_messages_color` | bubble colour, chat colour, accent, theme colour |
| **friend** | Someone you added, who accepted. | `Contact` with `friend: true` | contact (on screen), buddy, connection |
| **friend request** | Asking someone to be your friend, until they accept, decline or block. | `request` | invite, message request, connection request |
| **block** | Nothing from them reaches you; they can't add or message you. | `blocked` | ban, mute (mute is for chats) |
| **friends of friends** | Someone who shares a friend with you. Their friend request says **who you both know**. | `vouch`, `friends_of_friends` | mutual friends, connections, network |
| **ignore** | Quieter than block: their messages fold away and don't notify (#94). | `ignored` | hide, mute |
| **recovery words** | The 24 words that get your account back. | `RecoveryWords`, `words` | recovery phrase, seed, seed phrase, mnemonic, backup words |
| **safety code** | The short code two friends compare to check it's really them. | `safety_code` | safety number, fingerprint, verification code |
| **identity key** | The key that proves messages come from your account. Shown only under "Show details". | `IdentityId`, `identity` | public key, account key, user id |
| **replace your recovery words** | Making new words, and with them a new identity key, if someone else may have seen the old ones. Friends and chats stay; the old words stop working. | `replace_recovery_words`, `KeyChange`, `key_change` | rotate, reset words, regenerate, change your key (on screen) |
| **friend recovery** | Friends you choose each keep a **piece** of your recovery words; enough of them together can help you back in. | `recovery`, `FriendRecovery` | social recovery, guardians, trusted contacts |
| **piece** | One friend's part of your recovery words, in friend recovery. It opens nothing on its own. | `Share` | share (on screen), shard, fragment, key part |
| **help link** | What a new device shows so friends can send it their pieces (`selfchat://help/…`). | `HelpRequest` | recovery link, invite |
| **help code** | The short code a friend compares with you, in person or on a call, before helping. | `HelpRequest::code` | safety code (that's between two friends), PIN, verification code |
| **app lock** | Your PIN, or the computer's own unlock, to open selfchat on this device. | `AppLock`, `lock` | passcode, screen lock, password |
| **the computer's own unlock** | What unlocks the app lock instead of the PIN, by its own name: **Windows Hello**, **Touch ID**, **your Mac's password**, **your computer's password** (Linux). | `system_unlock`, `hello` (old field) | biometrics, system auth |
| **status** | What you choose: **Online**, **Away**, **Do not disturb**, **Invisible**. Also what friends see. | `UserStatus` (what you choose), `Presence` (what friends see) | presence (on screen), availability, state |

## Devices

| Write | Means | Code | Never |
|---|---|---|---|
| **device** | A computer or phone signed in to your account. | `device`, `DeviceInfo` | client, session, install, instance |
| **This device** | The device you're using, in any list. | `this_device` | current device, local device |
| **add a device** | Signing in a new device to your account. | `link` (old, see below) → `add_device` in new code | link a device, pair a device, sync a device |
| **device code** | The 8-character code (`7KQ2-M9XD`) a new device shows while you add it. | `LinkCode` (old) → `DeviceCode` | link code, pairing code, linking code |
| **remove a device** | Taking a device off your account. | `remove_device` | unlink, revoke, delete |
| **device removal** | The signed note that you removed a device, which friends' apps and community servers keep so they refuse it. Docs and code only; on screen it's just removing a device. | `DeviceRemoval`, `device_removals` | revocation, blacklist, certificate revocation |
| **device key** | A device's own key, certified by your identity key. Docs only. | `DeviceKey`, `DeviceCert` | node key, endpoint key |

## Adding friends

| Write | Means | Code | Never |
|---|---|---|---|
| **friend link** | The link anyone can use to send you a friend request. | `FriendLink` | invite link, profile link, contact link |
| **friend code** | The short code you show someone in person so they can add you. | `FriendCode` | invite code, add code, PIN |
| **Reset my link** | Making old friend links stop working (#90). | `reset_friend_link` | revoke, rotate (on screen) |
| **invite token** | The secret in a friend link (`t=`) that a first request sends back. Docs and code only. | `invite`, `invite_token` | link code, key (for this) |
| **Slow down bots** | The Privacy setting that makes a stranger's first request carry a proof of work. "Proof of work" in docs and code only. | `require_first_contact_work`, `ProofOfWork` | captcha, PoW (on screen), anti-spam |
| **invite** | Only for groups and communities: asking someone to join one. | `invite` | (never for friends; that's a friend request) |
| **group invite** | A group someone who isn't your friend added you to, waiting on the Friends page until you **join**, **decline** or **block**. | `invited_by`, `accept_invite`, `decline_invite` | group request, pending group |
| **Privacy** | The settings page for who can reach you and what they see, with five pages: **Friend requests** (switches: anyone with your link or code, friends of friends, people in your groups), **Direct messages** (messages from people who aren't your friends: on, as a request, off), **Who sees your profile**, **Pictures and files** (show, blur until clicked, don't download), **Online and typing**. | `PrivacySettings`, `RequestSwitches`, `MessagesFrom`, `ProfileTo`, `MediaRule`, `OnlineTo`, `invites_from_anyone` | permissions, DM settings, safety settings |
| **trusted website** | A website whose links open straight away. Links to any other website ask first ("Open this link?") and show where they really go. Kept on each device; **Forget trusted websites** in Privacy clears them. | `trustedSites`, `openLink`, `LinkCheckDialog` | allowlist, safe list, whitelist, domain (on screen) |

## Chats

| Write | Means | Code | Never |
|---|---|---|---|
| **chat** | Any conversation. | `chat`, `Chat*` | conversation, thread (we don't have threads) |
| **direct chat** | A chat between you and one friend. | `direct`, `direct_chat_id`, `ChatKind::Direct` | DM (on screen), private chat, 1:1 |
| **group** | A chat with several friends, end-to-end encrypted, no server. | `group`, `ChatKind::Group` | group chat, group DM, channel, room |
| **Direct messages** | The home tab in the title bar, which lists your direct chats and groups; and, in its chat list, the section and filter for direct chats. Nowhere else. | `/direct` route, `people` filter | DMs, Inbox, Chats, People |
| **message** | One thing sent in a chat: text, files, or both. | `Message` | post, chat (for one message) |
| **file** | Anything attached to a message, pictures included. | `attachment`, `blob` (stored bytes) | attachment (on screen), media, upload |
| **link preview** | The card, picture or player a message shows for its first link, made by the sender's device. | `Embed`, `embed` (wire) | embed (on screen), unfurl, link card |
| **message link** | A link to one message, or (**Copy picture link**, **Copy video link**, **Copy file link**) to one of its files. Only people already in that chat or channel can open it. | `selfchat://message/…`, `MessageLink` | permalink, jump link, media link |
| **reaction**, **reply**, **forward**, **pin**, **edit** | What you can do to a message. | same words | react-to, quote, share (for forward) |
| **delete for everyone**, **delete for me** | Deleting a message. | `delete_for_everyone`, `delete_for_me` | unsend, retract, remove (for messages) |
| **clear** | Deleting a chat's messages from this device only. | `clear_chat` | wipe, empty, purge |
| **close** | Taking a chat off the list until something new arrives. | `close_chat` | archive, hide |
| **mute** | No notifications from a chat, for a while or for good. | `mute_chat`, `muted_until` | silence, snooze |
| **Waiting**, **Sent**, **Delivered**, **Read**, **Not sent** | Message ticks. "Sent" also covers a message waiting on their mailbox. | `MessageStatus`; `Stored` shows as Sent | Seen, Received, Queued, Failed |

## Calls

Voice calls between you and one friend, in a direct chat. Groups and
communities have voice channels instead.

| Write | Means | Code | Never |
|---|---|---|---|
| **call** | A voice call with a friend. The chat's button says **Voice call**; everywhere else it's "call". | `call`, `Call*` | phone call, voice chat, ring (for the call) |
| **ring** | What your devices do while a friend calls you. Every device of yours that's online rings. | `Ring` | buzz, alert |
| **answer**, **decline** | Taking a call, or saying no to it. | `answer_call`, `decline_call` | accept, pick up, reject |
| **hang up** | Ending a call, or giving up while it rings. | `hang_up` | end call, leave, disconnect |
| **missed call** | A call nobody answered. It shows in the chat for both people. | `CallOutcome::Missed` | unanswered call |
| **Mute microphone**, **Unmute microphone** | Stopping your voice reaching the call, and letting it through again. Only ever with "microphone": **mute** on its own is for chats. | `microphone` | turn off microphone, mic off, silence |
| **Turn off sound**, **Turn on sound** | Hearing nothing from a call; your microphone turns off too, and comes back as it was when you turn sound on. Unmuting the microphone turns sound back on. | `deafened`, `set_deafened` | deafen, undeafen, mute speaker |
| **microphone**, **speaker** | The devices a call uses: the microphone you talk into, and where you hear the call (built-in speakers, headphones or Bluetooth). Picked in **Settings › Voice and video**, or from the arrows next to the call's buttons; **Same as the system** follows the computer's own choice. | `microphone`, `speaker`, `CallDevices` | input, output, audio device, mic |
| **Call details** | The numbers behind a call, for the curious: how it's connected, round trip, jitter, packet loss, sending and receiving rates, levels, codec, the path's networks and the safety codes to compare. Opened from the call bar. | `CallStats`, `call_stats` | stats for nerds, diagnostics, debug info, statistics (on screen) |
| **push to talk** | Your voice is sent only while you hold a key you choose. | `PushToTalk`, `talk`, `ptt` (sound names) | hold to talk, PTT (on screen) |
| **voice activity** | Your voice is sent while you're talking: louder than the **sensitivity**, which is automatic unless you set it. | `VoiceActivity`, `sensitivity_db` | voice detection, VAD, input sensitivity, input mode (on screen: **Send your voice**) |
| **noise suppression**, **echo cancellation**, **automatic gain control** | What selfchat does to your microphone's sound, each its own switch; together, **sound processing**. | `Processing` | noise cancelling, noise reduction, AEC, AGC (on screen) |
| **microphone test**, **Hear yourself** | Trying your microphone outside a call: a level meter, and your own voice played back. | `MicTest` | mic check, loopback, monitoring |
| **Reconnecting…** | A call whose connection dropped, while selfchat gets it back. If it can't, the call ends as dropped. | `reconnecting`, `reconnected` | rejoining, retrying |

## Communities (community servers)

| Write | Means | Code | Never |
|---|---|---|---|
| **community server** | The server that runs communities (selfchat/community-server). | `selfchat-community`, `community_server` | guild, instance, homeserver, hub |
| **community** | A place for a group of people on a community server: its channels, members and roles. One server can run several. | `Community` | space, server (for a community), guild, workspace, hub |
| **Live** | Someone is sharing a screen or game window in a voice channel. | `screen` | broadcasting |
| **Show the game I'm playing** | A setting (Settings › **Games**): selfchat finds the game running on this computer and shows it to your friends and communities. **Where it shows** turns it off for friends or for one community. | `detect_games`, `useGames` | process scanning, detect games (on screen) |
| **Share game audio** | Include sound from the app window you share in a voice channel. | `GameAudio` | loopback (on screen) |
| **Game activity** | The game you're playing: its name and for how long. Friends see it, and so do your communities. In a voice channel it can also have details and a **Join game** link you add. On screen it reads **Playing** and the game's name. | `GameActivity`, `Playing`, `SetGame` | rich presence (on screen) |
| **channel** | A place to talk inside a community, the word most people already know. **Voice channel** for voice. | `Channel` | room, chat (for a channel) |
| **category** | A heading in a community's channel list that groups channels and voice channels; it can be folded. | `Category` | section, folder, group |
| **role**, **member**, **moderator**, **owner** | People and permissions in a community. Moderators can also delete messages in a group. | same words | admin (use owner or moderator), mod |
| **community picture**, **community banner** | The square picture beside a community's name, and the wide one above its channels. "Picture" and "Banner" on its own settings page. | `picture`, `banner`, `PictureKind` | icon, logo, cover, avatar (on screen) |
| **ban**, **lift a ban** | Removing someone from a community so they can't join again, and letting them join again. **Bans** lists them. Only for communities. | `Ban`, `Unban`, `bans` | block (that's for people you know), blacklist, unban (on screen) |
| **moderator log** | What moderators did in a community, newest first: who removed, banned or deleted what, and when. | `ModeratorLog`, `LogEntry`, `moderator_log` | audit log, activity, history |
| **delete a community** | The owner removing it and everything in it, for everyone, for good. Leaving is something else. | `delete_community` | close, disband, remove, destroy |
| **owner link** | The link `selfchat-community owner-link` shows (or the server prints in its logs on first start) to paste into the app. Whoever opens it first creates a community on that server and becomes its owner. It works once, for an hour. | `OwnerLink`; the secret in it is the **owner token** (docs and code only) | setup link, admin link, claim link, invite (that's for joining) |

## Mailboxes

This is where words drifted most, so it's spelled out.

A **mailbox** holds your messages, files and backups while your devices
are off, so nothing gets missed. It can't read them. "Mailbox" is the
job; there are two kinds of thing that do it:

- the **built-in mailbox**: a mailbox inside the desktop app, working
  while that computer is on. In lists it's called **This device**.
- a **mailbox server**: selfchat-server running as a mailbox for you, on
  a home server, a NAS, a Raspberry Pi or a rented server. It's on all
  the time. People give it a **mailbox name** ("Home server").

Your **mailboxes** are all of these together. A friend's mailbox can also
hold your messages if they offer and you accept.

| Write | Means | Code | Never |
|---|---|---|---|
| **mailbox** | Anything that holds your mail while your devices are off. | `mailbox` | node, personal node, relay, inbox (for the whole thing), store-and-forward |
| **built-in mailbox** | The mailbox inside the desktop app. "This device" in lists. | `builtin`, `BuiltInMailbox` | local node, embedded node, personal node |
| **mailbox server** | selfchat-server running as a mailbox for one person. | `MailboxServer`, `mailbox_server`; old: `node`, `PersonalNode`, `selfchat-node` | personal node, node, personal server, home server (as a kind), server that's always on, self-hosted node |
| **mailbox name** | The name you give a mailbox server; all your devices see it. | `name` (`SetName`) | label, alias, nickname |
| **add a mailbox server** | Connecting a mailbox server to your account. On screen: "Add a mailbox server". | `add_mailbox_server` | add a node, add a server that's always on |
| **setup command** | The command you paste on the server to set it up; it holds a **setup token**. | `SetupToken`, `SELFCHAT_SETUP` | install command, join command, setup code |
| **pair** | What a mailbox server and your device do when they're connected to your account, and the CLI's `pair` command. Only for mailbox servers. | `pair`, `Pair` | link (for mailboxes), register, claim |
| **pairing link** | The link `selfchat-server pair` shows (or the server prints in its logs) to paste into the app. | `PairingLink` | pairing code (on screen), setup link, node link |
| **forget a device** | Making a mailbox stop holding mail and backups for one of your devices. | `Unpair` (old) → `forget_device` | unpair (on screen), kick, remove (for this) |
| **remove a mailbox** | Your devices stop using it. What it holds stays on the server. | `remove_mailbox` | unpair, delete, disconnect |
| **owner** | The person a mailbox server is paired with. | `owner`, `OwnerCommand` | admin, user |
| **hold** | What a mailbox does with mail: "holds your messages". | `Hold` | store, queue, buffer, cache |
| **leave** a message on a mailbox / **collect** your messages | Sending to a mailbox when a device is off / picking mail up. | `deposit` / `fetch`, `collect` | drop, push, pull, sync |
| **Hold messages for my friends** | Letting friends' messages wait on your mailboxes too. | `HoldSettings`, `hold` | relay for friends, share my mailbox, host friends |
| **offer** | Asking a friend whether your mailbox may hold their messages ("Dave offers to hold your messages"). | `MailboxOffer` | invite, request (that's a friend request) |
| **inbox** | One person's anonymous slot on a mailbox. Code and server docs only, never on screen. | `inbox`, `InboxKey` | mailbox (for one slot), queue |

## Network

| Write | Means | Code | Never |
|---|---|---|---|
| **direct** | Devices talking straight to each other. | `direct`, `is_ip` | peer-to-peer (on screen), P2P, local |
| **relay** | A server that passes encrypted traffic (messages, files and calls) between two devices when they can't connect directly. It can't read anything. A call shows **Direct** or **Through a relay**; a chat's header also says **Through their mailbox** when your devices can't connect. | iroh relay, `relay` | mailbox, proxy, TURN (that's a call relay) |
| **push relay** | The server that wakes phones for new messages. | `selfchat-push-relay` | push server, notification server |
| **GIF relay** | A server that searches GIFs for apps without a key of their own, so the GIF service never sees who's searching (selfchat/gif-relay). selfchat runs one; anyone can run their own. | `selfchat-gif-relay`, `gif_relay` | GIF proxy, GIF server, relay (on its own, for GIFs) |
| **call relay** | The server that passes voice channel audio and video when a direct path fails. Calls between two devices use the **relay** instead. | TURN | relay (on its own, for voice channels) |
| **Connection check** | The settings page that shows what's working. | `connection_check` | diagnostics, network test, health check (on screen) |

## Backups

| Write | Means | Code | Never |
|---|---|---|---|
| **backup** (noun), **back up** (verb) | A copy of your chats and friends, locked with your recovery words. | `backup` | backup (as a verb), export (on screen), snapshot |
| **backup file** | A backup you save yourself ("Save a backup file"). | `export_backup` | export, archive |
| **mailbox backup** | The backup your mailbox server keeps each day. | `backup` on the server | cloud backup, server backup |
| **backup storage** | A place your backups go: your mailbox servers, and storage you add ("Add backup storage"), such as S3-compatible storage, Google Drive or OneDrive. Its **keys** stay on the device they're typed on. | `BackupStorage`, `backup_storage` | backup destination, backup target, remote, cloud backup, cloud storage, backup location, credentials (on screen) |
| **Google Drive**, **OneDrive** | Backup storage you sign in to with your own app. Product names, fine on screen, as are **Google** and **Microsoft** for the accounts. Your app is a **Google project** with an **OAuth client**, or a Microsoft **app registration**; its **Client ID** and **Client secret** (Google), or **Application (client) ID** (Microsoft), keep their own labels. | `GoogleDrive`, `OneDrive`, `SignInClient` | cloud account, linked account, API keys |
| **Sign out** | Removing your account from this device: its chats, files, settings and keys. Your other devices and your recovery words keep the account; you sign in again with them. In your profile menu and Settings › Your devices. | `remove_from_this_device` | log out, remove selfchat, delete account (it isn't one) |
| **Sign in**, **Sign in again**, **Disconnect** | For storage you sign in to. **Sign in again** when the account ended the sign-in. **Disconnect** takes the sign-in off this device only; **Remove** takes the storage off all your devices. Neither deletes backups. | `BackupSignIn`, `sign_in`, `disconnect_backup_storage` | log in, link, authorize, connect, sign out (as the button) |
| **When to back up** | Each storage's choice: every hour, every 6 hours, every day, every week, **Keep in sync** (soon after something changes) or **Only when I ask**. | `BackupSchedule` | frequency, live backup, continuous backup, manual backup |

## Words for actions

| Write | When | Never |
|---|---|---|
| **Add** | Putting something on your account or a list: a friend, a device, a mailbox server. | Register, Connect |
| **New group**, **Create a community** | Making a group or a community. | Start a group, Make a group |
| **Remove** | Taking it off the list. Nothing is destroyed. | Delete, Unlink, Unpair |
| **Delete** | Destroying data for good: messages, files, backups. | Remove, Erase, Purge |
| **Forget** | Only for a mailbox forgetting one of your devices. | Unpair |
| **Decline**, **Block**, **Ignore** | Answering someone you don't want to hear from. | Reject, Deny, Ban |
| **Turn on** / **Turn off** | Switches. | Enable / Disable (on screen) |
| **Save** | Keeping a change you typed. | Apply, Submit, Confirm (except a real confirmation) |

## Settings pages

The page names, in sidebar order. Code ids in brackets; links use
`/settings#id`, and sub-pages `/settings#id/sub`.

- You: **Profile** (`profile`), **Recovery words** (`recovery`), **Your devices** (`devices`)
- Privacy and safety: **Privacy** (`privacy`, with sub-pages, #94), **Blocked and ignored** (`blocked`; "Blocked people" until #94)
- Messages: **Sounds** (`sounds`), **Voice and video** (`voice`), **Files** (`media`)
- Mailbox and backups: **Mailbox** (`node`, one sub-page per mailbox, and **Hold messages for friends** at `node/friends`), **Backups** (`backups`), **Connection check** (`connection`)
- This device: **Running in the background** (`background`), **Storage** (`storage`), **Appearance** (`appearance`), **About and updates** (`about`)

## Old names kept for compatibility

These are on the wire or on people's disks, so they can't change. Use
them only where the code needs them, and call the thing by its standard
word everywhere else, including the comment next to it.

| Old name | Where | Standard word | When you touch it |
|---|---|---|---|
| `selfchat/node/1` | Connection protocol name | mailbox server | keep |
| `selfchat/link/1` | Connection protocol name | add a device | keep |
| `selfchat/dm/1` | Connection protocol name | device to device | keep |
| `NodeRequest`, `NodeResponse`, JSON tags | selfchat-proto | mailbox server | keep the JSON; rename the Rust types with a `pub type` alias for the old name |
| `space` | JSON field of signed events (`selfchat/event/v1`) | community | keep the JSON and the signed text; the Rust field is `community` |
| `selfchat-node` crate | selfchat/mailbox-server | mailbox server | rename to `selfchat-mailbox` in one server pull request; the app follows when it next pins the tag |
| `--mode personal-node`, `SELFCHAT_MODE=personal-node` | selfchat-server | `mailbox` | accept both; show `mailbox` in help and docs |
| `unpair` (CLI) | selfchat-server | `forget` | add `forget`, keep `unpair` working |
| `nodes` table, `PersonalNode`, `personal_nodes()` | selfchat/client | mailbox server | rename the type and functions; keep the table name |
| `LinkCode`, `link` in device code | selfchat/client | device code, add a device | rename in new code |
| `name` on `Profile` | selfchat/client, selfchat-proto | username | keep the JSON field; rename in new code |
| `avatar` | everywhere | picture | keep in code; never on screen |
| `/settings#node` | app links | Mailbox page | keep the link |

## Examples and test data

- People: **Alice**, **Bob**, **Carol**, **Dave** (then Erin, Frank). Never a real person's name.
- Devices: "Alice's laptop", "Alice's phone". Mailbox servers: "Home server", "Attic server".
- Codes and keys in docs: obviously fake (`7KQ2-M9XD`, `selfchat://pair/…`), never one that works.
