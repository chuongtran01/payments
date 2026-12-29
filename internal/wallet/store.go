// Package wallet is the wallet service: accounts, balances, and the ledger
package wallet

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/chuongtran01/payments/internal/platform/apperr"
	"github.com/chuongtran01/payments/internal/wallet/walletdb"
	"github.com/chuongtran01/payments/internal/wallet/walletevents"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The generated models double as our domain types for now.
// The aliases mean callers only ever import package wallet, never walletdb
type (
	Account        = walletdb.Account
	AccountBalance = walletdb.AccountBalance
	Entry          = walletdb.Entry
	NewAccount     = walletdb.CreateAccountParams
	Direction      = walletdb.EntryDirection
	Kind           = walletdb.AccountKind
)

const (
	Debit  = walletdb.EntryDirectionDebit
	Credit = walletdb.EntryDirectionCredit

	KindWallet = walletdb.AccountKindWallet
	KindSystem = walletdb.AccountKindSystem
)

// ErrAccountNotFound is returned when a requested account does not exist.
// It wraps apperr.ErrorNotFound, so the HTTP layer answers with a 404
var ErrAccountNotFound = fmt.Errorf("account %w", apperr.ErrNotFound)

// ErrAccountExists is returned when an account would break a uniquesness rule:
// one wallet per owner and currency, one system account per name and currency
var ErrAccountExists = fmt.Errorf("%w: account already exists", apperr.ErrConflict)

// Store is the wallet's data access layer, often called a repository. It wraps the sqlc queries, and owns database transactions.
type Store struct {
	pool    *pgxpool.Pool
	reports *pgxpool.Pool // long reads: statements, trial balances, reconciliations
	q       *walletdb.Queries
	tx      pgx.Tx // set by WithTx
}

func (s *Store) WithTx(tx pgx.Tx) *Store {
	return &Store{
		pool:    s.pool,
		reports: s.reports,
		q:       s.q.WithTx(tx),
		tx:      tx,
	}
}

// NewStore returns a new Store that uses the given connection pool.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{
		pool:    pool,
		reports: pool,
		q:       walletdb.New(pool),
	}
}

// long reads, get their own pool
func (s *Store) ReportsOn(pool *pgxpool.Pool) *Store {
	s.reports = pool
	return s
}

// CreateAccount opens a new account. OwnerID is nil for system accounts.
func (s *Store) CreateAccount(ctx context.Context, a NewAccount) (Account, error) {
	var acc Account

	err := s.inTx(ctx, func(q *walletdb.Queries) error {
		var err error
		acc, err = q.CreateAccount(ctx, a)
		if err != nil || acc.Kind != KindWallet {
			return err
		}
		return enqueue(ctx, q, walletevents.WalletCreated, acc.ID, eventWallet(acc))
	})

	if isUniqueViolation(err) {
		return Account{}, ErrAccountExists
	}
	if err != nil {
		return Account{}, fmt.Errorf("create account: %w", err)
	}

	return acc, nil
}

// Account returns the account with the given ID, or ErrAccountNotFound if it does not exist.
func (s *Store) Account(ctx context.Context, id uuid.UUID) (Account, error) {
	account, err := s.q.GetAccount(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return Account{}, ErrAccountNotFound
	}
	if err != nil {
		return Account{}, fmt.Errorf("get account: %s: %w", id, err)
	}
	return account, nil
}

func (s *Store) SystemAccount(ctx context.Context, name, currency string) (Account, error) {
	acc, err := s.q.GetSystemAccount(ctx, walletdb.GetSystemAccountParams{
		Name:     name,
		Currency: currency,
	})

	if errors.Is(err, pgx.ErrNoRows) {
		return Account{}, ErrAccountNotFound
	}

	if err != nil {
		return Account{}, fmt.Errorf("get system account %s %s: %w", name, currency, err)
	}

	return acc, err
}

// Balance returns an account's balance, derived from its entries by the account_balances view. Amounts are minor units of the account's currency.
func (s *Store) Balance(ctx context.Context, accountID uuid.UUID) (AccountBalance, error) {
	balance, err := s.q.GetAccountBalance(ctx, accountID)
	if errors.Is(err, pgx.ErrNoRows) {
		return AccountBalance{}, ErrAccountNotFound
	}
	if err != nil {
		return AccountBalance{}, fmt.Errorf("get account balance: %s: %w", accountID, err)
	}
	return balance, nil
}

// Entries returns a page of an accounts' entries, newest first.
// Pass 0 as before for the first page, thene the id of the last entry you received.
func (s *Store) Entries(ctx context.Context, id uuid.UUID, before int64, limit int32) ([]Entry, error) {
	if before <= 0 {
		before = math.MaxInt64
	}
	entries, err := s.q.ListEntriesByAccount(ctx, walletdb.ListEntriesByAccountParams{
		AccountID: id,
		BeforeID:  before,
		PageSize:  limit,
	})
	if err != nil {
		return nil, fmt.Errorf("list entries: %s: %w", id, err)
	}
	return entries, nil
}

func isUniqueViolation(err error) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	return ok && pgErr.Code == "23505" // unique_violation
}
