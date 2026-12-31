-- Fails if two dead letters share a topic and an offset: decide which to keep first.
ALTER TABLE dead_letters DROP CONSTRAINT dead_letters_pkey;
ALTER TABLE dead_letters DROP COLUMN partition;
ALTER TABLE dead_letters RENAME COLUMN event_type TO subject;
ALTER TABLE dead_letters RENAME COLUMN "offset" TO seq;
ALTER TABLE dead_letters RENAME COLUMN topic TO stream;
ALTER TABLE dead_letters ADD PRIMARY KEY (stream, seq);
