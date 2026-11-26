# selfchat community server

The server that runs communities: their channels, voice channels and
categories, members and roles, for people who want a shared place instead
of only direct chats and groups. Anyone can run one, with Docker or
without.

- The app reaches it over iroh by the server's key: no domain,
  certificate or open port.
- People sign in with their selfchat identity: no accounts or passwords.
- Everything a community has is stored on its server, in SQLite or
  PostgreSQL. Channel messages aren't end-to-end encrypted: whoever runs
  the server can read them, and the app says so.

It's being built in Phase 5: Communities (the plan is selfchat/client#177).
For now the server starts, keeps its key, is reachable by it, and makes
owner links; communities, channels and signing in come next.

```sh
selfchat-community run          # start the server
selfchat-community owner-link   # a link to create a community and own it
selfchat-community status       # what it holds
```

To run one with Docker, see [docs/docker.md](docs/docker.md).

The other parts of selfchat each have their own repository:
[selfchat/client](https://github.com/selfchat/client) (the app),
[selfchat/proto](https://github.com/selfchat/proto) (the protocol),
[selfchat/server](https://github.com/selfchat/server) (the mailbox server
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

To run the database tests against PostgreSQL too, point
`SELFCHAT_TEST_POSTGRES_URL` at an empty database:

```sh
docker run -d --rm --name pg -e POSTGRES_PASSWORD=test -p 127.0.0.1:55432:5432 postgres:17-alpine
SELFCHAT_TEST_POSTGRES_URL=postgres://postgres:test@127.0.0.1:55432/postgres cargo test --workspace
```

Licensed under the [AGPL-3.0-or-later](LICENSE).
