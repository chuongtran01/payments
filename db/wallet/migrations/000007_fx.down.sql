BEGIN;

DROP TABLE fx_quotes;
-- Only the fx accounts no entry refers to: the others are history, and stay.
DELETE FROM accounts a
WHERE a.kind = 'system' AND a.name IN ('fx', 'fx_fees')
  AND NOT EXISTS (SELECT 1 FROM entries e WHERE e.account_id = a.id);

COMMIT;
