-- Events go to Kafka now: the topic and the event-type header replace the
-- subject, and the services no longer write it. A default lets them leave it
-- out, while a version that still writes it can run beside them during a
-- rolling update. A later migration drops it, once no running version uses it.
ALTER TABLE outbox ALTER COLUMN subject SET DEFAULT '';
