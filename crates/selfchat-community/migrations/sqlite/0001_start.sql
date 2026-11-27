-- The community server's own settings, as text.
CREATE TABLE meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

-- Owner links: whoever opens one first creates a community and becomes
-- its owner. Only the token's hash is kept. Times are seconds since the
-- epoch.
CREATE TABLE owner_tokens (
    token_hash TEXT PRIMARY KEY,
    created_at BIGINT NOT NULL,
    expires_at BIGINT NOT NULL,
    used_at BIGINT
);
