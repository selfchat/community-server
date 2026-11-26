# selfchat community server

The server that runs communities: their channels, members, roles and
invites, for people who want a shared place instead of only direct chats
and groups. It's being built in Phase 5: Communities; for now this holds
the first shapes the rest of the plan builds on (see
`crates/selfchat-community/src/lib.rs`).

The other parts of selfchat each have their own repository:
[selfchat/client](https://github.com/selfchat/client) (the app),
[selfchat/proto](https://github.com/selfchat/proto) (the protocol),
[selfchat/server](https://github.com/selfchat/server) (the mailbox server
and the push relay) and
[selfchat/gif-relay](https://github.com/selfchat/gif-relay) (the GIF relay).

```sh
cargo test --workspace
```

`selfchat-proto` comes from selfchat/proto by tag. While it's private,
cargo needs read access to it: with `CARGO_NET_GIT_FETCH_WITH_CLI=true`,
cargo uses git and your usual GitHub sign-in.

Licensed under the [AGPL-3.0-or-later](LICENSE).
