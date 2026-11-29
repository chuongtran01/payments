BEGIN;

-- Restore the index on account_id alone before dropping its replacement, so
-- entries is never without an index on account_id.
CREATE INDEX entries_account_id_idx ON entries (account_id);
DROP INDEX IF EXISTS entries_account_id_id_idx;

-- Remove the seeded settlement accounts, but only those no entry uses: the
-- ledger is append-only, so a used account has to stay.
DELETE FROM accounts a
WHERE a.kind = 'system'
  AND a.name = 'settlement'
  AND a.currency IN ('EUR', 'GBP', 'JPY', 'USD')
  AND NOT EXISTS (SELECT 1 FROM entries e WHERE e.account_id = a.id);

DROP INDEX IF EXISTS accounts_system_name_currency_idx;
DROP INDEX IF EXISTS accounts_wallet_owner_currency_idx;

ALTER TABLE accounts DROP CONSTRAINT IF EXISTS accounts_kind_owner_check;
ALTER TABLE accounts DROP COLUMN IF EXISTS kind;

DROP TYPE IF EXISTS account_kind;

COMMIT;
