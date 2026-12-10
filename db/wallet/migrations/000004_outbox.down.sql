BEGIN;

DROP TRIGGER outbox_notify ON outbox;
DROP FUNCTION outbox_notify();
DROP TABLE outbox;   -- its index goes with it

COMMIT;