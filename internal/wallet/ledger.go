package wallet

import (
	"context"
	"fmt"

	"github.com/chuongtran01/payments/internal/platform/postgres"
	"github.com/chuongtran01/payments/internal/wallet/walletdb"
	"github.com/chuongtran01/payments/internal/wallet/walletevents"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Posting is one line of a transaction: money in or out of one account.
type Posting struct {
	AccountID uuid.UUID
	Direction Direction
	Amount    int64  // minor units of the account's currency
	Currency  string // ISO 4217 currency code, e.g. "USD"
}

// NewTransaction is a transaction we want to record
type NewTransaction struct {
	Description string
	Postings    []Posting
}

// Transaction is a posted journal entry, together with its entries.
type Transaction struct {
	walletdb.Transaction
	Entries []Entry `json:"entries"`
}

// inTx runs fn inside a database transaction, handing it queries bound to that
// transaction. It commits when fn returns nil, and rolls back otherwise. If the
// transaction collides with another one, all of it runs again, fn included.
func (s *Store) inTx(ctx context.Context, fn func(q *walletdb.Queries) error) error {
	if s.tx != nil {
		return fn(s.q)
	}

	return postgres.Retry(ctx, func() error {
		return s.tryTx(ctx, fn)
	})
}

// inTx runs fn inside a database transaction, handling it queries bound to that transaction. it commits when fn returns nil, and rolls back otherwise
func (s *Store) tryTx(ctx context.Context, fn func(*walletdb.Queries) error) error {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}

	// Rollback is a no-op once the transaction has commited, so deferring it cover every early return, including panics.
	defer tx.Rollback(ctx)

	if err := fn(walletdb.New(tx)); err != nil {
		return fmt.Errorf("tx fn: %w", err)
	}

	// Deferred contraints, like our balance check, run here, at commit
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit tx: %w", err)
	}
	return nil
}

// PostTransaction records a transaction and all of its entries atomically:
// either every entry is stored, or none are. Postgres rejects the whole thing
// at commit if its debits and credits don't balance.
func (s *Store) PostTransaction(ctx context.Context, newTx NewTransaction) (Transaction, error) {
	var posted Transaction
	err := s.inTx(ctx, func(q *walletdb.Queries) error {
		var err error
		posted, err = insertTransaction(ctx, q, newTx)
		return err
	})
	if err != nil {
		return Transaction{}, fmt.Errorf("post transaction: %w", err)
	}
	return posted, nil
}

func (s *Store) Deposit(ctx context.Context, settlement, w Account, amount int64) (Transaction, error) {
	var posted Transaction
	err := s.inTx(ctx, func(q *walletdb.Queries) error {
		var err error
		posted, err = insertTransaction(ctx, q, NewTransaction{
			Description: "deposit",
			Postings: []Posting{
				{AccountID: settlement.ID, Direction: Debit, Amount: amount, Currency: w.Currency},
				{AccountID: w.ID, Direction: Credit, Amount: amount, Currency: w.Currency},
			},
		})
		if err != nil {
			return err
		}
		return enqueue(ctx, q, walletevents.DepositCompleted, w.ID, walletevents.Deposit{
			TransactionID: posted.ID,
			Wallet:        eventWallet(w),
			Amount:        amount,
		})
	})
	if err != nil {
		return Transaction{}, fmt.Errorf("deposit: %w", err)
	}
	return posted, nil
}

// insertTransaction writes the journal row and one entry per posting. It uses
// q as given, so the caller decides which database transaction it runs in.
func insertTransaction(ctx context.Context, q *walletdb.Queries, newTx NewTransaction) (Transaction, error) {
	journal, err := q.CreateTransaction(ctx, newTx.Description)
	if err != nil {
		return Transaction{}, fmt.Errorf("insert transaction: %w", err)
	}

	posted := Transaction{Transaction: journal}
	for _, p := range newTx.Postings {
		entry, err := q.CreateEntry(ctx, walletdb.CreateEntryParams{
			TransactionID: journal.ID,
			AccountID:     p.AccountID,
			Direction:     p.Direction,
			Amount:        p.Amount,
			Currency:      p.Currency,
		})
		if err != nil {
			return Transaction{}, fmt.Errorf("insert entry: %w", err)
		}
		posted.Entries = append(posted.Entries, entry)
	}
	return posted, nil
}
