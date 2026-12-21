ALTER TABLE messages ADD COLUMN embed TEXT;

-- A preview can also be in an edit or a pin. Forget every copy when
-- the message (or its channel) goes away.
ALTER TABLE events ADD COLUMN preview_message TEXT REFERENCES messages(id) ON DELETE CASCADE;
CREATE INDEX events_by_preview ON events (preview_message) WHERE preview_message IS NOT NULL;
