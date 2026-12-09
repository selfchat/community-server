-- A community's own emoji: a name, and a picture kept like a file under
-- `file` (the file's bytes are in the data folder's `files/`, not in the
-- `files` table). A name is used once per community.
CREATE TABLE emoji (
    id TEXT PRIMARY KEY,
    community TEXT NOT NULL REFERENCES communities(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    file TEXT NOT NULL,
    mime TEXT NOT NULL,
    size BIGINT NOT NULL,
    created_by TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    UNIQUE (community, name)
);
