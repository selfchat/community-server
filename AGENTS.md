# Working on selfchat as an AI agent

Rules for AI coding agents in every selfchat repository: **selfchat/client** (the app), **selfchat/proto** (the protocol), **selfchat/mailbox-server** (the mailbox server and the push relay), **selfchat/community-server** (the community server) and **selfchat/gif-relay** (the GIF relay).
They add to [CONTRIBUTING.md](CONTRIBUTING.md), which applies to everyone; where
the two differ, this file wins for agents.

## Pull requests

- **One pull request per request.** When you're asked for several things at
  once, put them all on one branch and open one pull request, with one
  commit per change. Don't open a pull request per feature.
- Name the branch after the request as a whole, in lowercase with hyphens.
- **Label every pull request when you open it** (`gh pr create --label ...`):
  - one type: `enhancement` (new or changed behaviour), `bug` (a fix) or
    `documentation` (docs only);
  - every area it touches. selfchat/client: `area:core`, `area:ui`,
    `area:shell`, `area:ci`, `area:web`, `area:mobile`. selfchat/proto:
    `area:proto`, `area:ci`. selfchat/mailbox-server: `area:node`, `area:push`,
    `area:deploy`, `area:ci`. selfchat/community-server: `area:community`,
    `area:deploy`, `area:ci`. selfchat/gif-relay: `area:gifs`,
    `area:deploy`, `area:ci`;
  - selfchat/client only: `release:minor` or `release:major` when the change is
    bigger than a patch release, or `no-release` when users won't notice it.
  If a label you need doesn't exist, create it (`gh label create`) and say so
  in the pull request. Keep labels up to date as commits are added.
- Write each commit message for someone reading `git log` later: what
  changed and why.
- The pull request description lists every change, how it was tested, and
  what's left out. Close issues with `Closes #12`, one per line, only for
  issues the pull request finishes; use `Part of #12` for the rest.
- **Mark finished issues complete.** When an issue is 100% complete (every
  item under "Done when" is done and on `main`), close it on GitHub as
  completed with a comment saying what finished it: `gh issue close 12
  --reason completed --comment "Done in #34: ..."`. Do this whenever you
  find one, including issues a merged pull request didn't close on its
  own. If anything is still missing, don't close it: tick what's done and
  comment with what's left.
- **Blocked by, when it is.** When an issue can't start until another is
  done (an app issue that needs server work, or the other way round), mark
  it "blocked by" that issue with GitHub's issue dependencies.
- **Don't merge pull requests.** A person merges them by hand (in selfchat/client,
  merging also tags a version). Push your commits, make sure CI passes,
  fix failures on the branch, and say the pull request is ready.
- Exception: a `selfchat-proto` change needs its own selfchat/proto pull
  request first, then a tag. The pull requests in the repositories that use
  it then pin that tag (see CONTRIBUTING.md). Never merge a path
  dependency.

## Safety

- Never install or uninstall selfchat builds on a machine where someone uses
  selfchat for real. Installs share one folder, so a test install replaces
  theirs. Test with `cargo test`, dev builds, or on CI.
- Never delete a real app's data folder or its OS key-store entry.
- Keep secrets out of the repositories, logs and pull requests. Signing keys
  and deploy keys live in GitHub secrets.

## Naming

Every idea in selfchat has one word, the same in every repository and
everywhere in them: app screens, docs, code, command output, logs,
issues, pull requests and release notes. **Read
[`.claude/skills/naming/SKILL.md`](.claude/skills/naming/SKILL.md) before
naming or describing anything**, and use its words. For example, the app
and the server both say *mailbox server*, never *personal node*. A new
idea gets its word there first, in every repository.

## Writing

- Plain words in the app, commits, pull requests, issues and release notes.
- Don't name other products. Describe the behaviour instead.
- Use generic names (Alice, Bob, Carol, Dave) in placeholders, examples,
  sample data, tests and docs. Never a real person's name, including the
  people working on selfchat.

## Titles and descriptions

Everything people read follows one format, so the app and the
repositories sound like one product. Write for someone using the app,
not for someone reading the code.

### In the app (settings, dialogs, empty states)

- **Page and dialog titles:** a short noun or verb phrase in sentence
  case, no full stop: "Privacy", "Blocked people", "Create a community".
- **Page and dialog descriptions:** one sentence, two at most, under
  about 100 characters, saying what you can do here: "Choose who can
  reach you if they aren't your friend." Details go in the rows.
- **Row titles:** the thing itself, sentence case, no full stop, the
  same words as its switch or menu: "Messages from anyone".
- **Row details:** one sentence about what it does or what changes, with
  a full stop: "People who aren't your friends can write to you without
  sending a request first." Leave it out if the title says it all.
- **Buttons:** a verb, sentence case: "Join", "Decline all", "Create
  community". Danger in red, never the only way out.
- Second person ("you", "your"), plain words from the naming skill, no
  jargon, no exclamation marks.

### Pull requests

- **Title:** what people get, as a release-note headline. Sentence
  case, no full stop, about 60 characters at most: "Friend requests you
  approve, and privacy settings". Never an internal name or file.
- **Description,** in this order:
  1. One or two sentences: what changes for people using the app.
  2. `Closes #12` lines, one per issue (`Part of #12` when it doesn't
     finish it).
  3. `## Changes`: bold headings per area, bullets under each, each
     bullet one change in plain words.
  4. `## How it was tested`
  5. `## Left out`: what isn't done and why, with issue links.
  6. `## Release notes` (selfchat/client): short bullets for people who
     use the app.

### Issues

- **Title:** what someone should be able to do, or what's wrong, in
  plain words: "Approve friend requests from your link", "The logo
  fades out on the light theme".
- **Description:** `## Why` (one or two sentences), `## Done when` (a
  checklist people can tick), and `## Not included` when it helps.

## Database changes (selfchat/community-server)

**Every change to the database must reach the servers already running.**
Someone who updates their community server gets the new schema when it
starts, with nothing to do by hand, and keeps everything it holds.

The database is changed only by the sqlx migration files in
`crates/selfchat-community/migrations/`, which every server applies once,
in order, when it starts. sqlx records a checksum of each file it applied,
so a server refuses to start if an applied file has changed.

- **Never edit, rename, reorder or delete a migration file that has been
  merged.** Add a new one at the end, with the next number.
- **Add it to both `sqlite/` and `postgres/`**, with the same name.
- Steps only add (`CREATE TABLE`, `ALTER TABLE ... ADD COLUMN`). A new
  column needs a default or must allow NULL, so existing rows still read.
- A new table or column that `migrate` (SQLite to PostgreSQL) should carry
  over goes in `src/migrate.rs` too.
- Two branches adding a file with the same number: whichever merges
  second renumbers its file to the next free one.
- `every_old_version_upgrades_and_keeps_everything` starts from each past
  version with a community in use. Make it read or write what you added.

## Checks before you push

**Work in batches.** Implement several issues, then run the full checks
below once, push once, and fix what fails. Don't push or wait for CI
after each issue: every push restarts all the checks, and our runner
does one job at a time. While coding, running just the test for the
change you made is fine.

- selfchat/client: `cargo test --workspace`, `cargo clippy --workspace
  --all-targets`, `pnpm typecheck`. After changing Tauri commands or shared
  types, run `pnpm bindings` and commit `src/app/core/bindings.ts`.
- selfchat/proto, selfchat/mailbox-server, selfchat/community-server and
  selfchat/gif-relay: `cargo test --workspace`, `cargo clippy --workspace
  --all-targets`. In selfchat/proto, after changing API types, run
  `cargo run -p selfchat-proto --features specta --bin export-api-types`
  and commit `packages/server-api`.
- On Windows, building OpenSSL needs Strawberry Perl:
  `OPENSSL_SRC_PERL=C:/Strawberry/perl/bin/perl.exe`.
