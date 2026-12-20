# Run a community server without Docker

For Linux with systemd, on x86-64 or ARM64. With Docker, see
[docker.md](docker.md), which also explains opening the port and what to
back up.

## Install

```sh
curl -fsSL https://github.com/selfchat/community-server/releases/latest/download/install.sh | sh
```

It installs `selfchat-community`, sets up a systemd service with a user of
its own, starts it and prints the **owner link**. Whoever opens that link
first in the selfchat app creates a community on this server and becomes its
owner. It works once, for an hour. For another:

```sh
sudo -u selfchat-community selfchat-community owner-link
```

It's a separate program from the mailbox server. Both can run on one machine.

## Update

Run the same command again. The server's key and communities stay. To pick a
version, put `SELFCHAT_VERSION=0.7.0` before `sh`.

## Look after it

```sh
sudo -u selfchat-community selfchat-community status   # what it holds
journalctl -u selfchat-community                       # its logs
```

Back up `/var/lib/selfchat-community`: the server's key, the files people
sent and, with SQLite, the database. If the key is lost, people can't reach
the server at its address again.

## PostgreSQL for a large community

Make a database, then put its address in
`/etc/selfchat-community/community.env`:

```sh
SELFCHAT_DATABASE_URL=postgres://selfchat:<password>@127.0.0.1:5432/selfchat
```

If the server already holds communities, move them before starting it again:

```sh
sudo systemctl stop selfchat-community
sudo systemd-run --pipe --wait -q -p User=selfchat-community \
  -p EnvironmentFile=/etc/selfchat-community/community.env \
  selfchat-community migrate --to postgres
sudo systemctl start selfchat-community
```

Everything moves, or nothing does if something goes wrong. The SQLite
database is left as it was. `owner-link` and `status` need the address too:
run them with the same `systemd-run`, with the command's name at the end.

## Remove

```sh
sudo systemctl disable --now selfchat-community
sudo rm /etc/systemd/system/selfchat-community.service /usr/local/bin/selfchat-community
```

That keeps `/var/lib/selfchat-community`. Deleting it deletes the server's
key and its communities for good.
