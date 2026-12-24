package wallet

import (
	"bytes"
	"context"
	"fmt"

	"github.com/chuongtran01/payments/internal/platform/apperr"
	"github.com/chuongtran01/payments/internal/wallet/walletdb"
	"github.com/chuongtran01/payments/internal/wallet/walletevents"
	"github.com/google/uuid"
)

var ErrInsufficientFunds = apperr.NewRule("insufficient_funds", "insufficient funds")

func (s *Store) Transfer(ctx context.Context, src, dst Account, amount int64, currency string) (Transaction, error) {
	from, to, currency := src.ID, dst.ID, src.Currency
	var posted Transaction

	err := s.inTx(ctx, func(q *walletdb.Queries) error {
		if err := lockInOrder(ctx, q, from, to); err != nil {
			return err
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
		if err != nil {
			return err
		}
		return enqueue(ctx, q, walletevents.TransferCompleted, from, walletevents.Transfer{
			TransactionID: posted.ID,
			From:          eventWallet(src),
			To:            eventWallet(dst),
			Amount:        amount,
		})
	})

	if err != nil {
		return Transaction{}, fmt.Errorf("transfer: %w", err)
	}
	return posted, nil
}

// Lock both wallets in a fixed order, lowest ID first, whichever is the
// sender. If A→B locked A then B while B→A locked B then A, each would
// hold one lock and wait for the other: a deadlock. With one order for
// everyone, the second transfer waits at the first lock holding nothing.
func lockInOrder(ctx context.Context, q *walletdb.Queries, a, b uuid.UUID) error {
	if bytes.Compare(a[:], b[:]) > 0 {
		a, b = b, a
	}
	for _, id := range []uuid.UUID{a, b} {
		if _, err := q.LockAccount(ctx, id); err != nil {
			return fmt.Errorf("lock account %s: %w", id, err)
		}
	}
	return nil
}
