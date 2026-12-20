# Working on selfchat

These rules apply to every selfchat repository: **selfchat/client** (the app), **selfchat/proto** (the protocol), **selfchat/mailbox-server** (the mailbox server and the push relay), **selfchat/community-server** (the community server) and **selfchat/gif-relay** (the GIF relay).

## Picking up work

The roadmap is GitHub milestones called phases (Phase 3: Everyday messaging,
Phase 4: Calls, and so on), with the same names in every repository. Each issue sits in the phase that needs it.

- **Assign yourself before you start.** That's how others know it's taken.
  If someone is already assigned, ask them first.
- **Open a draft pull request early**, with `Closes #12` in the description.
  It shows the work is under way and links it to the issue. Mark it ready
  for review when it's done.
- **Stopping?** Unassign yourself and leave a comment on the issue saying
  where you got to, so someone else can carry on.
- **No issue yet?** Open one in the right phase first, unless it's a quick
  fix.
- To see who's doing what, open the phase's milestone: each open issue
  shows who it's assigned to.

## Branches

- `main` is always releasable. Nothing is pushed to it directly; every
  change goes through a pull request. Releases are the only exception
  (`pnpm release` commits the version bump and tags it).
- Branch from an up-to-date `main`. Name branches after the change, in
  lowercase with hyphens: `mailbox-server`, `fix-api-types-publish`,
  `status-menu`.
- Keep branches short-lived, merged within days. A branch can hold several
  related changes: one commit per change, in one pull request. Each commit
  should leave `main` working.
- **Branches are deleted as soon as they're merged.** GitHub does this
  automatically. Delete your local copy too:
  `git checkout main && git pull && git branch -d <branch>`.
- **Abandoned branches are removed weekly.** A scheduled job
  (`.github/workflows/stale-branches.yml`) deletes any branch with no commits
  for 30 days and no open pull request. To keep one, open a draft pull
  request for it.
- Tags are permanent: never delete or move a pushed tag.
- Pull requests are merged by squashing: one commit on `main` per pull
  request, titled with the pull request's title. `main` stays linear.
- Text is stored with Unix line endings (`.gitattributes`), whatever your
  computer; Git converts on checkout.
- Dependabot opens one grouped update a week per kind of dependency
  (`.github/dependabot.yml`), a week after each release, like pnpm's
  `minimumReleaseAge`.
- `.github/CODEOWNERS` asks the maintainers to review. Rules that protect
  `main` and release tags are in `.github/rulesets/`, to apply once the
  repository is public (the free plan has none for private repositories).
- Sign your commits if you can (`git config commit.gpgsign true` with an
  SSH or GPG key added to GitHub), so GitHub shows them as Verified.

## Pull requests

- Merges are **squash merges only**, so `main` gets one commit per pull
  request. The commit uses the pull request's title and description, so
  write both for someone reading `git log` later.
- Title: what changes, in plain words ("Short friend links", "Fix
  publishing @selfchat/server-api").
- Description: what changed and why, how it was tested, and what's left
  out. Close issues with `Closes #12`, one per line.
- Merge only when CI passes. If a check fails, fix it on the branch;
  don't merge around it.
- Work that needs another repository: protocol changes land in
  selfchat/proto first (see below). Link the pull requests to each other.

## Protocol changes

`selfchat-proto` lives in selfchat/proto. selfchat/mailbox-server,
selfchat/community-server, selfchat/gif-relay and the app pin it by tag. The app
also pins `selfchat-mailbox` from selfchat/mailbox-server, which must be built on
the same protocol tag, or the app gets two copies of it that don't fit
together.

1. Change `selfchat-proto` in a selfchat/proto pull request and bump the
   workspace version (`0.26.0` → `0.27.0` for a breaking change).
2. Merge it, then tag `main`: `git tag -a v0.27.0 -m "selfchat-proto v0.27.0"`.
   The tag publishes `@selfchat/server-api`, the API types for the web
   client.
3. In each repository that uses it, point `selfchat-proto` at the new tag
   in a pull request. In selfchat/mailbox-server, tag a release after merging, so
   the app can pin a `selfchat-mailbox` on the same protocol.
4. In selfchat/client, pin both tags in one pull request.

While both sides change together, use a path dependency locally, such as
`{ path = "../proto/crates/selfchat-proto" }`, but never merge one.

## Releases

- Desktop app: merging a pull request into `main` in selfchat/client
  **only tags a version.** It goes up one patch (label the pull request
  `release:minor` or `release:major` for more, or `no-release` for no
  version), with the release notes in the tag.
- **`pnpm release` publishes.** Run it when it's time for people to get an
  update, not after each merge. It takes the newest tag and the notes of
  every tag since the last published release, so one release can bring
  many. The build (`.github/workflows/build.yml`) then publishes the
  installers, the signed update feed and the notes on selfchat/client's
  releases page. `pnpm release --dry-run` only shows what it would bring.
- Servers: a `vX.Y.Z` tag in selfchat/mailbox-server or
  selfchat/community-server publishes that version on the repository's
  own releases page (Linux binaries and deploy files) and as a Docker
  image (`ghcr.io/selfchat/server`, `ghcr.io/selfchat/community`).
- Release notes come from the pull request's `## Release notes` section:
  short bullets, in plain words, for people who use the app. Without the
  section, the pull request's title is used.
- A version without a pull request: `pnpm release X.Y.Z` from an
  up-to-date `main` tags and publishes it.
- Test the build pipeline without publishing:
  `gh workflow run build.yml -R selfchat/client -f tag=<branch> -f publish=false`.
- Never install or uninstall selfchat builds on a machine where someone
  uses selfchat for real. Installs share one folder, so a test install
  replaces theirs. Test on CI or a spare machine.

## Writing

- Plain words, in the app and in commits, pull requests, issues and
  release notes.
- Don't name other products. Describe the behaviour instead
  ("downloads in the background; click Restart to update").
- Keep secrets out of repositories: signing keys and deploy keys live in
  GitHub secrets.

## Licence

selfchat is licensed under the [AGPL-3.0-or-later](LICENSE). By sending a
pull request you agree that your contribution is licensed the same way.
