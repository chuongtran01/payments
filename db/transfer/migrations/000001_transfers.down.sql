BEGIN;

-- Steps first: they refer to transfers. Indexes go with their tables.
DROP TABLE IF EXISTS transfer_steps;
DROP TABLE IF EXISTS transfers;

COMMIT;