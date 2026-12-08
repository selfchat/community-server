-- The name and name colour each person shows with in every community on
-- this server (SetProfile). Kept apart from members, so it outlives
-- leaving and joining again. An empty name: not set.
CREATE TABLE profiles (
    identity TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    name_color TEXT,
    updated_at BIGINT NOT NULL
);
