# Run a community server with Docker

A community server is reached by its own key over iroh, like your devices
and mailbox servers, so it needs no domain, certificate or open port. It
works behind a home router. Opening one UDP port (7481) lets apps connect
straight to it instead of through a relay: see [Open the port](#open-the-port).

Everything a community has is stored on its server. Channel messages aren't
end-to-end encrypted: whoever runs the server can read them. Direct chats
and groups never go through a community server. The server keeps signed
device removals from members so a removed device can't sign in again
unless you add it back.

> **Not ready for people yet.** The server holds communities, channels,
> messages with link previews and invites, and speaks the community protocol
> (`selfchat_proto::community`), but the app can't connect to it yet.

## 1. Start it

Download `docker-compose.yml` from the newest release on the
[releases page](https://github.com/selfchat/community-server/releases/latest),
then, in the same folder:

```sh
docker compose up -d
```

That pulls `ghcr.io/selfchat/community` (x86-64 and ARM64) and keeps the
server running after restarts. Or, without Compose:

```sh
docker run -d --name selfchat-community --restart unless-stopped --network host \
  -v selfchat-community-data:/var/lib/selfchat-community ghcr.io/selfchat/community:latest
```

### From a checkout

To try changes before they're released, build the image from a checkout of
selfchat/community-server instead of pulling it:

```sh
cd deploy
docker compose -f docker-compose.yml -f docker-compose.build.yml up -d --build
```

The build fetches the protocol from the public selfchat/proto over https, so it
needs no key or token. Or build the image on its own:

```sh
docker build -f deploy/Dockerfile -t ghcr.io/selfchat/community .
```

## 2. Become the owner

On its first start, the server prints an **owner link** in its logs:

```sh
docker compose logs selfchat-community
```

Whoever opens it first in the selfchat app creates a community on this
server and becomes its owner. It works once, for an hour. For another:

```sh
docker compose exec selfchat-community selfchat-community owner-link
```

## 3. See what it holds

```sh
docker compose exec selfchat-community selfchat-community status
```

shows the server's id, its relay, the database and its size, how many
communities it holds and people are in them, and the owner links still
waiting.

## PostgreSQL for a large community

SQLite, one file in the data folder, is enough for most communities. For a
large one, add PostgreSQL. Put a password in a `.env` file next to the
compose files (letters and digits only, since it goes into an address):

```sh
echo "SELFCHAT_POSTGRES_PASSWORD=$(openssl rand -hex 24)" > .env
docker compose -f docker-compose.yml -f docker-compose.postgres.yml up -d
```

PostgreSQL only listens on this machine (`127.0.0.1:5432`; set
`SELFCHAT_POSTGRES_PORT` in `.env` if that's taken).

### Move an existing server to PostgreSQL

A server that already holds communities in SQLite can move them. Put the
password in `.env` as above, then stop the server, move, and start it again:

```sh
alias compose='docker compose -f docker-compose.yml -f docker-compose.postgres.yml'
docker compose stop
compose run --rm selfchat-community migrate --to postgres
compose up -d
```

Everything moves, or nothing does if something goes wrong. People's apps and
invite links keep working, because the server's key stays in the data
volume, with the files people sent. The SQLite database (`community.db`) is
left as it was; delete it once you've seen that everything is there.

## What to back up

- **`selfchat-community-data`**: the server's key (`server.key`), the
  files people sent in channels (`files/`) and, with SQLite, the database
  (`community.db`). Every invite link carries the key: if it's lost,
  people can't reach the server at that address again.
- **`selfchat-community-postgres`**, if you use PostgreSQL: the
  communities themselves. Back it up with `pg_dump`, not by copying files
  from a running database.

## Settings

| Variable | Default | What it does |
|---|---|---|
| `SELFCHAT_DATA_DIR` | `/var/lib/selfchat-community` | The key, files sent in channels and the SQLite database |
| `SELFCHAT_DATABASE_URL` | none (SQLite) | `postgres://…` to use PostgreSQL |
| `SELFCHAT_NO_RELAYS` | off | Don't use public relays: only apps that can reach this machine directly can connect |
| `RUST_LOG` | `info` | More detail in the logs, e.g. `debug` |

## Why host networking

`docker-compose.yml` uses the machine's own network, so apps on the same
network find the server by themselves and connect directly at once,
instead of through a relay first.

## Open the port

The server listens on UDP port 7481. Without it open,
apps still connect, through a public relay, which is slower and limits
voice channels. Open it and they connect straight to the server:

```sh
sudo ufw allow 7481/udp
```

Or open it in your host's firewall panel. Without host networking, publish
it too: `ports: ["7481:7481/udp"]`. If another program already uses 7481,
the server picks a free port and says so in the logs; apps then connect
through a relay.

## The Mainline DHT

Where it can, the server publishes its address to the Mainline DHT, so
apps can find it by its key alone, even after it moves to a new address.
Many hosts block that traffic. The server checks once at start and, if it
can't reach the DHT, leaves it out and says so in the logs. Nothing to set:
its links carry its relay, and apps remember the addresses they last
reached it at.

To leave the DHT out on purpose, start the server with `--no-dht`. In
`docker-compose.yml`, add this to the `selfchat-community` service:

```yaml
    command: ["run", "--no-dht"]
```

## Clean up

```sh
docker compose down -v
```

`-v` deletes the volumes too: the server's key and its communities, for
good.
