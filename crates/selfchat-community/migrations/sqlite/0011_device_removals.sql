-- Each person's newest signed device removals as one bounded JSON list.
-- Keep them even if they leave and later join again.
CREATE TABLE device_removals (
    identity TEXT PRIMARY KEY,
    removals TEXT NOT NULL
);
