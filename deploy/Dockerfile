# syntax=docker/dockerfile:1
# Image for selfchat-community, built from source (x86-64 and ARM64).
# From the repository root:
#   docker build --ssh default -f deploy/Dockerfile -t ghcr.io/selfchat/community .
# selfchat-proto comes from selfchat/proto, private for now. The build
# fetches it with your SSH agent (--ssh default), or with a GitHub token
# that can read it:
#   docker build --secret id=github_token,env=GH_TOKEN -f deploy/Dockerfile .
# Neither stays in the image: both are used during that one step only.

FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
ENV CARGO_NET_GIT_FETCH_WITH_CLI=true
# GitHub's published SSH host key.
RUN mkdir -p -m 0700 /root/.ssh \
 && echo 'github.com ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl' > /root/.ssh/known_hosts
# selfchat/proto over https with the token if there is one, otherwise over
# SSH. The rewrite lives in this step's environment only, never in a file.
RUN --mount=type=ssh,required=false \
    --mount=type=secret,id=github_token,required=false \
    --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    export GIT_CONFIG_COUNT=1 GIT_CONFIG_VALUE_0=https://github.com/selfchat/proto \
 && if [ -s /run/secrets/github_token ]; then \
      GIT_CONFIG_KEY_0="url.https://x-access-token:$(cat /run/secrets/github_token)@github.com/selfchat/proto.insteadOf"; \
    else \
      GIT_CONFIG_KEY_0="url.git@github.com:selfchat/proto.insteadOf"; \
    fi \
 && export GIT_CONFIG_KEY_0 \
 && cargo build --release -p selfchat-community --locked \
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
