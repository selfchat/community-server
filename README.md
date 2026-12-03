# selfchat community server

The server that runs communities: their channels, voice channels and
categories, members and roles, for people who want a shared place instead
of only direct chats and groups. Anyone can run one, with Docker or
without.

- The app reaches it over iroh by the server's key: no domain,
  certificate or open port. Open UDP 7481 and apps connect straight to it
  instead of through a relay.
- People sign in with their selfchat identity: no accounts or passwords.
- Everything a community has is stored on its server, in SQLite or
  PostgreSQL. Channel messages aren't end-to-end encrypted: whoever runs
  the server can read them, and the app says so.
- Voice channels go through the server too: each person sends their voice
  to it once, and it passes it on to everyone else in the channel. So its
  upload grows with each listener for each person talking: from about 40
  to about 150 kbit/s each, depending on the voice quality the apps
  choose. Up to 25 people per voice channel.

It's being built in Phase 5: Communities (the plan is selfchat/client#177).
The server holds communities, channels, categories, messages (with files,
mentions and pinned messages), members and invites, signs people in with
their selfchat identity, sends changes live, and passes voice on in voice
channels, over the community protocol (`selfchat_proto::community`). Roles
and signed history come next.

```sh
selfchat-community run          # start the server
selfchat-community owner-link   # a link to create a community and own it
selfchat-community status       # what it holds
```

Pushing a `v*` tag publishes a release: the static Linux binaries and the
Docker image `ghcr.io/selfchat/community` are built and published by
[selfchat/community-server-releases](https://github.com/selfchat/community-server-releases),
as `community-vX.Y.Z` releases (`.github/workflows/release.yml` pushes the
tag there).

To run one with Docker, see [docs/docker.md](docs/docker.md).

The other parts of selfchat each have their own repository:
[selfchat/client](https://github.com/selfchat/client) (the app),
[selfchat/proto](https://github.com/selfchat/proto) (the protocol),
[selfchat/mailbox-server](https://github.com/selfchat/mailbox-server) (the mailbox server
and the push relay) and
[selfchat/gif-relay](https://github.com/selfchat/gif-relay) (the GIF relay).

## Working on it

```sh
cargo test --workspace
cargo run -p selfchat-community -- run --data-dir ./data
```

`selfchat-proto` comes from selfchat/proto by tag. While it's private,
cargo needs read access to it: with `CARGO_NET_GIT_FETCH_WITH_CLI=true`,
cargo uses git and your usual GitHub sign-in.

To run the tests against PostgreSQL too, point `SELFCHAT_TEST_POSTGRES_URL`
at a PostgreSQL server; the end-to-end tests make a database of their own
for each test, so the user needs to be allowed to create databases:

```sh
docker run -d --rm --name pg -e POSTGRES_PASSWORD=test -p 127.0.0.1:55432:5432 postgres:17-alpine
SELFCHAT_TEST_POSTGRES_URL=postgres://postgres:test@127.0.0.1:55432/postgres cargo test --workspace
```

Licensed under the [AGPL-3.0-or-later](LICENSE).
