ALTER TABLE channels ADD COLUMN slow_mode_seconds BIGINT;
ALTER TABLE channels ADD COLUMN voice_kbps BIGINT;
CREATE INDEX messages_author_time ON messages(channel, author, sent_at);
