package wallet

import (
	"bytes"
	"context"
	"fmt"

	"github.com/chuongtran01/payments/internal/platform/apperr"
	"github.com/chuongtran01/payments/internal/wallet/walletdb"
	"github.com/google/uuid"
)

var ErrInsufficientFunds = apperr.NewRule("insufficient_funds", "insufficient funds")

func (s *Store) Transfer(ctx context.Context, from, to uuid.UUID, amount int64, currency string) (Transaction, error) {
	var posted Transaction
	err := s.inTx(ctx, func(q *walletdb.Queries) error {
		// Lock both wallets in a fixed order, lowest ID first, whichever is the
		// sender. If A→B locked A then B while B→A locked B then A, each would
		// hold one lock and wait for the other: a deadlock. With one order for
		// everyone, the second transfer waits at the first lock holding nothing.
		first, second := from, to
		if bytes.Compare(from[:], to[:]) > 0 {
			first, second = to, from
		}
		for _, id := range []uuid.UUID{first, second} {
			if _, err := q.LockAccount(ctx, id); err != nil {
				return fmt.Errorf("lock account %s: %w", id, err)
			}
		}

		b, err := q.GetAccountBalance(ctx, from)
		if err != nil {
			return fmt.Errorf("get balance %s: %w", from, err)
		}
		if b.Balance < amount {
			return fmt.Errorf("wallet %s: %w", from, ErrInsufficientFunds)
		}

		posted, err = insertTransaction(ctx, q, NewTransaction{
			Description: "transfer",
			Postings: []Posting{
				{AccountID: from, Direction: Debit, Amount: amount, Currency: currency},
				{AccountID: to, Direction: Credit, Amount: amount, Currency: currency},
			},
		})
		return err
	})
	if err != nil {
		return Transaction{}, fmt.Errorf("transfer: %w", err)
	}
	return posted, nil
}
