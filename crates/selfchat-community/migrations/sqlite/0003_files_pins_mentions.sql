-- Files in messages, pinned messages and mentions.

-- Identities the message mentions, as a JSON list.
ALTER TABLE messages ADD COLUMN mentions TEXT NOT NULL DEFAULT '[]';
ALTER TABLE messages ADD COLUMN pinned_by TEXT;
ALTER TABLE messages ADD COLUMN pinned_at BIGINT;
CREATE INDEX messages_pinned ON messages (channel, pinned_at);

-- A file's bytes are in the data folder's files/ under its id. `message`
-- stays empty until a message carries it; one that never does is thrown
-- away after a day.
CREATE TABLE files (
    id TEXT PRIMARY KEY,
    community TEXT NOT NULL REFERENCES communities(id) ON DELETE CASCADE,
    channel TEXT NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
    uploader TEXT NOT NULL,
    message TEXT REFERENCES messages(id) ON DELETE CASCADE,
    position BIGINT NOT NULL DEFAULT 0,
    name TEXT NOT NULL,
    mime TEXT NOT NULL,
    size BIGINT NOT NULL,
    width BIGINT,
    height BIGINT,
    created_at BIGINT NOT NULL
);
CREATE INDEX files_by_message ON files (message, position);
