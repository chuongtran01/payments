package wallet_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const problems = `
SELECT 'unbalanced: ' || currency FROM entries GROUP BY currency
HAVING sum(CASE direction WHEN 'debit' THEN amount ELSE -amount END) <> 0
UNION ALL
SELECT 'overdrawn: ' || b.name FROM account_balances b
JOIN accounts a ON a.id = b.account_id
WHERE a.kind = 'wallet' AND b.balance < 0
UNION ALL
SELECT 'holds account off: ' || b.currency FROM account_balances b
JOIN accounts a ON a.id = b.account_id
WHERE a.kind = 'system' AND a.name = 'holds' AND b.balance <> (
	SELECT coalesce(sum(amount), 0) FROM holds h
	WHERE h.currency = b.currency AND h.status = 'held'
)
`

func checkBooks(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()

	rows, _ := pool.Query(context.Background(), problems)
	found, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatalf("check the books: %v", err)
	}
	for _, p := range found {
		t.Error(p)
	}
}
