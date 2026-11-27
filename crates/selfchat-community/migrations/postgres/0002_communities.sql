-- Communities and what they hold. Times are seconds since the epoch,
-- except messages and events (milliseconds). Ids are random base64url.

CREATE TABLE communities (
    id TEXT PRIMARY KEY,            -- the community's key
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    owner TEXT NOT NULL,            -- identity
    created_at BIGINT NOT NULL
);

CREATE TABLE members (
    community TEXT NOT NULL REFERENCES communities(id) ON DELETE CASCADE,
    identity TEXT NOT NULL,
    role TEXT NOT NULL,             -- owner, moderator, member
    joined_at BIGINT NOT NULL,
    PRIMARY KEY (community, identity)
);
CREATE INDEX members_by_identity ON members (identity);

CREATE TABLE bans (
    community TEXT NOT NULL REFERENCES communities(id) ON DELETE CASCADE,
    identity TEXT NOT NULL,
    banned_at BIGINT NOT NULL,
    PRIMARY KEY (community, identity)
);

CREATE TABLE categories (
    id TEXT PRIMARY KEY,
    community TEXT NOT NULL REFERENCES communities(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    position BIGINT NOT NULL
);

-- category NULL: above every category. position counts within its list.
CREATE TABLE channels (
    id TEXT PRIMARY KEY,
    community TEXT NOT NULL REFERENCES communities(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    kind TEXT NOT NULL,             -- text, voice
    topic TEXT NOT NULL DEFAULT '',
    category TEXT,
    position BIGINT NOT NULL
);
CREATE INDEX channels_by_community ON channels (community);

CREATE TABLE messages (
    id TEXT PRIMARY KEY,
    channel TEXT NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
    author TEXT NOT NULL,
    text TEXT NOT NULL,
    nonce TEXT NOT NULL,
    reply_to TEXT,
    sent_at BIGINT NOT NULL,
    edited_at BIGINT,
    UNIQUE (channel, author, nonce)
);
CREATE INDEX messages_by_channel ON messages (channel, sent_at, id);

CREATE TABLE reactions (
    message TEXT NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
    emoji TEXT NOT NULL,
    identity TEXT NOT NULL,
    at BIGINT NOT NULL,
    PRIMARY KEY (message, emoji, identity)
);

CREATE TABLE invites (
    code TEXT PRIMARY KEY,
    community TEXT NOT NULL REFERENCES communities(id) ON DELETE CASCADE,
    made_by TEXT NOT NULL,
    uses BIGINT NOT NULL DEFAULT 0,
    max_uses BIGINT,
    expires_at BIGINT,
    revoked BIGINT NOT NULL DEFAULT 0,
    created_at BIGINT NOT NULL
);
CREATE INDEX invites_by_community ON invites (community);

-- Every change, numbered across the server, for catching up.
CREATE TABLE events (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    community TEXT NOT NULL,
    at BIGINT NOT NULL,
    body TEXT NOT NULL              -- the EventKind, as JSON
);
CREATE INDEX events_by_community ON events (community, id);
