-- Roles, permissions and reports. Times are seconds since the epoch.

-- A community's roles. 'everyone' (position 0) is every member's; a
-- higher position is above. permissions: a JSON list of names.
CREATE TABLE roles (
    community TEXT NOT NULL REFERENCES communities(id) ON DELETE CASCADE,
    id TEXT NOT NULL,
    name TEXT NOT NULL,
    color TEXT,
    position BIGINT NOT NULL,
    listed BIGINT NOT NULL DEFAULT 0,
    permissions TEXT NOT NULL DEFAULT '[]',
    PRIMARY KEY (community, id)
);

-- Who has which role, besides everyone.
CREATE TABLE member_roles (
    community TEXT NOT NULL REFERENCES communities(id) ON DELETE CASCADE,
    identity TEXT NOT NULL,
    role TEXT NOT NULL,
    PRIMARY KEY (community, identity, role)
);

-- Overrides per channel and category: a JSON list of PermissionOverride.
ALTER TABLE channels ADD COLUMN overrides TEXT NOT NULL DEFAULT '[]';
ALTER TABLE channels ADD COLUMN follows_category BIGINT NOT NULL DEFAULT 1;
ALTER TABLE categories ADD COLUMN overrides TEXT NOT NULL DEFAULT '[]';

-- Every community gets the roles a new one starts with; moderators keep
-- what they could do as the Moderators role.
INSERT INTO roles (community, id, name, color, position, listed, permissions)
    SELECT id, 'everyone', 'everyone', NULL, 0, 0, '["viewChannel","sendMessages","attachFiles","addReactions","joinVoice","speak","invite"]' FROM communities;
INSERT INTO roles (community, id, name, color, position, listed, permissions)
    SELECT id, 'moderators', 'Moderators', 'aqua', 1, 1, '["mentionEveryone","manageMessages","muteOthers","moveOthers","manageChannels","removeMembers","banMembers"]' FROM communities;
INSERT INTO member_roles (community, identity, role)
    SELECT community, identity, 'moderators' FROM members WHERE role = 'moderator';

-- Reports of a message or a person, for the community's moderators.
CREATE TABLE reports (
    id TEXT PRIMARY KEY,
    community TEXT NOT NULL REFERENCES communities(id) ON DELETE CASCADE,
    reporter TEXT NOT NULL,
    identity TEXT NOT NULL,
    message TEXT,
    channel TEXT,
    text TEXT NOT NULL DEFAULT '',
    reason TEXT NOT NULL DEFAULT '',
    at BIGINT NOT NULL,
    closed_at BIGINT,
    closed_by TEXT
);
CREATE INDEX reports_open ON reports (community, closed_at, at);
