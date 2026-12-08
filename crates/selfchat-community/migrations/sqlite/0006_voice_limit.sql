-- A voice channel's most people at once; NULL for any number.
ALTER TABLE channels ADD COLUMN voice_limit BIGINT;
