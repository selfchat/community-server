# syntax=docker/dockerfile:1
# Image for selfchat-community, built from source (x86-64 and ARM64).
# From the repository root:
#   docker build -f deploy/Dockerfile -t ghcr.io/selfchat/community .
# selfchat-proto comes from the public selfchat/proto over https.

FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --release -p selfchat-community --locked \
 && cp target/release/selfchat-community /usr/local/bin/selfchat-community

FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --home /var/lib/selfchat-community --create-home selfchat \
 && chmod 0700 /var/lib/selfchat-community
COPY --from=build /usr/local/bin/selfchat-community /usr/local/bin/selfchat-community
USER selfchat
# The server's key (server.key) and, with SQLite, the database
# (community.db). Back this folder up: every invite link depends on the key.
# Apps connect straight to the server on this port when it's open.
EXPOSE 7481/udp
ENV SELFCHAT_DATA_DIR=/var/lib/selfchat-community
VOLUME /var/lib/selfchat-community
# Reached over iroh by its key: no ports to open.
HEALTHCHECK --interval=30s --timeout=10s --start-period=30s CMD ["selfchat-community", "status"]
ENTRYPOINT ["selfchat-community"]
CMD ["run"]
