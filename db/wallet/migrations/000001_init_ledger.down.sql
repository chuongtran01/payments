-- Reverses 000001_init_ledger.up.sql, in reverse order of creation.
-- Dropping a table also drops its triggers and indexes.
BEGIN;

DROP VIEW IF EXISTS account_balances;

DROP TABLE IF EXISTS entries;
DROP TABLE IF EXISTS transactions;
DROP TABLE IF EXISTS accounts;

DROP FUNCTION IF EXISTS forbid_ledger_changes();
DROP FUNCTION IF EXISTS check_transaction_balance();

DROP TYPE IF EXISTS entry_direction;

COMMIT;
