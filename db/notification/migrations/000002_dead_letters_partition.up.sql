-- Dead letters come from Kafka now: a record is named by its topic, partition
-- and offset. Offsets count per partition, so two dead letters can share a
-- topic and an offset. Rows from NATS keep partition 0, their sequence as the
-- offset. "offset" is a reserved word: quote it.
ALTER TABLE dead_letters RENAME COLUMN stream TO topic;
ALTER TABLE dead_letters RENAME COLUMN seq TO "offset";
-- What the record is: its event-type header, where NATS had a subject.
ALTER TABLE dead_letters RENAME COLUMN subject TO event_type;
ALTER TABLE dead_letters ADD COLUMN partition integer NOT NULL DEFAULT 0;
ALTER TABLE dead_letters DROP CONSTRAINT dead_letters_pkey;
ALTER TABLE dead_letters ADD PRIMARY KEY (topic, partition, "offset");
