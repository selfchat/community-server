-- A community's picture and banner. The bytes are kept like a file's, in
-- the data folder's `files/` under `file`, not in the `files` table.
CREATE TABLE community_pictures (
    community TEXT NOT NULL REFERENCES communities(id) ON DELETE CASCADE,
    kind TEXT NOT NULL,             -- picture, banner
    file TEXT NOT NULL,
    mime TEXT NOT NULL,
    size BIGINT NOT NULL,
    PRIMARY KEY (community, kind)
);
CREATE INDEX community_pictures_by_file ON community_pictures (file);

-- Who banned them, by identity; NULL for bans from before this was kept.
ALTER TABLE bans ADD COLUMN banned_by TEXT;

-- What moderators did. Numbered within each community, so entries keep
-- their order when a database moves. `at` is milliseconds since the epoch.
CREATE TABLE moderator_log (
    community TEXT NOT NULL REFERENCES communities(id) ON DELETE CASCADE,
    id BIGINT NOT NULL,
    moderator TEXT NOT NULL,        -- identity
    at BIGINT NOT NULL,
    action TEXT NOT NULL,           -- the ModeratorAction, as JSON
    PRIMARY KEY (community, id)
);
