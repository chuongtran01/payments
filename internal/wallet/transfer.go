package wallet

import (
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
