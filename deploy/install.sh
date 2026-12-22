#!/bin/sh
# selfchat-community installer, for running a community server without Docker.
#
#   curl -fsSL https://github.com/selfchat/community-server/releases/latest/download/install.sh | sh
#
# Detects the CPU, installs the binary and a systemd service with a user of
# its own, starts it and prints the owner link. Run again to update.
# SELFCHAT_VERSION=0.9.0 picks a version; the newest otherwise.
set -eu

REPO="selfchat/community-server"
PREFIX="/usr/local/bin"
NAME="selfchat-community"
DATA="/var/lib/$NAME"

say() { printf '%s\n' "$*"; }
fail() { say "selfchat: $*" >&2; exit 1; }

[ "$(uname -s)" = "Linux" ] || fail "The community server runs on Linux. On other systems, use Docker."
command -v curl >/dev/null 2>&1 || fail "This needs curl. Install it and run this again."
command -v sha256sum >/dev/null 2>&1 || fail "This needs sha256sum (from coreutils). Install it and run this again."
command -v systemctl >/dev/null 2>&1 || fail "This needs systemd. Without it, use Docker: https://github.com/$REPO/blob/main/docs/docker.md"

case "$(uname -m)" in
  x86_64 | amd64) ARCH="x86_64" ;;
  aarch64 | arm64) ARCH="aarch64" ;;
  *) fail "This CPU ($(uname -m)) isn't supported yet. x86-64 and ARM64 are (a Raspberry Pi 3 or newer with a 64-bit system)." ;;
esac

SUDO=""
if [ "$(id -u)" -ne 0 ]; then
  command -v sudo >/dev/null 2>&1 || fail "Run this as root, or install sudo."
  SUDO="sudo"
fi

# Runs a command as the server's user. Root may have no sudo.
as_server() {
  if [ -n "$SUDO" ]; then
    sudo -u "$NAME" "$@"
  elif command -v runuser >/dev/null 2>&1; then
    runuser -u "$NAME" -- "$@"
  elif command -v sudo >/dev/null 2>&1; then
    sudo -u "$NAME" "$@"
  else
    fail "This needs runuser (from util-linux) or sudo. Install one and run this again."
  fi
}

# SELFCHAT_DOWNLOADS is another place to get the files: CI tests the
# installer with the binary it just built.
if [ -n "${SELFCHAT_DOWNLOADS:-}" ]; then
  BASE="$SELFCHAT_DOWNLOADS"
elif [ -n "${SELFCHAT_VERSION:-}" ]; then
  BASE="https://github.com/$REPO/releases/download/v${SELFCHAT_VERSION#v}"
else
  BASE="https://github.com/$REPO/releases/latest/download"
fi

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

# Downloads a release file and compares it with its checksum.
fetch() {
  curl -fsSL "$BASE/$1" -o "$TMP/$1" || fail "Couldn't download $BASE/$1."
  curl -fsSL "$BASE/$1.sha256" -o "$TMP/$1.sha256" || fail "Couldn't download the checksum for $1."
  (cd "$TMP" && sha256sum -c "$1.sha256" >/dev/null 2>&1) || fail "$1 didn't download whole, so it wasn't installed. Run this again."
}

BIN="$NAME-$ARCH-linux"
say "Downloading the community server for $ARCH…"
fetch "$BIN"
fetch "$NAME.service"

FIRST=""
$SUDO test -e "$DATA/server.key" || FIRST="yes"

if ! id "$NAME" >/dev/null 2>&1; then
  $SUDO useradd --system --user-group --home-dir "$DATA" --no-create-home --shell /usr/sbin/nologin "$NAME"
fi
$SUDO install -m 0755 "$TMP/$BIN" "$PREFIX/$NAME"
# Your own settings go here. The PostgreSQL address holds a password, so
# only root can read it.
$SUDO install -d -m 0700 /etc/selfchat-community
$SUDO install -m 0644 "$TMP/$NAME.service" "/etc/systemd/system/$NAME.service"
$SUDO systemctl daemon-reload
$SUDO systemctl enable "$NAME" >/dev/null 2>&1
$SUDO systemctl restart "$NAME"

# The key is there once it has started for the first time.
tries=0
until $SUDO test -s "$DATA/server.key" && $SUDO systemctl is-active --quiet "$NAME"; do
  tries=$((tries + 1))
  [ "$tries" -lt 30 ] || fail "It didn't start. See why with: journalctl -u $NAME"
  sleep 1
done
say "Your community server is running and starts with this machine."
say "Keep a copy of $DATA somewhere safe: it holds the server's key and its communities."

if [ -n "$FIRST" ]; then
  # A moment to reach a relay, so the link says how to get here quickly.
  tries=0
  while [ "$tries" -lt 15 ] && as_server "$PREFIX/$NAME" --data-dir "$DATA" status | grep '^Relay: none' >/dev/null; do
    tries=$((tries + 1))
    sleep 1
  done
  as_server "$PREFIX/$NAME" --data-dir "$DATA" owner-link
fi
