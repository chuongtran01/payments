package wallet

import (
	"context"
	"fmt"
	"iter"
	"strings"
	"time"

	"github.com/chuongtran01/payments/internal/fx"
	"github.com/chuongtran01/payments/internal/wallet/walletdb"
	"github.com/google/uuid"
)

type StatementLine struct {
	PostedAt      time.Time
	TransactionID uuid.UUID
	Description   string
	Amount        int64 // money in positive, money out negative
	Balance       int64
	Currency      string
}

var StatementHeader = []string{
	"date",
	"description",
	"amount",
	"balance",
	"currency",
	"transaction_id",
}

func (l StatementLine) Record() ([]string, error) {
	amount, err := fx.Format(l.Amount, l.Currency)
	if err != nil {
		return nil, err
	}

	balance, err := fx.Format(l.Balance, l.Currency)
	if err != nil {
		return nil, err
	}

	return []string{
		l.PostedAt.UTC().Format(time.RFC3339),
		cell(l.Description),
		amount,
		balance,
		l.Currency,
		l.TransactionID.String(),
	}, nil
}

// cell keeps text from being run as a formula when a CSV file is opened in a
// spreadsheet: a cell that starts with =, +, -, @, a tab or a carriage
// return gets a ' in front, which the spreadsheet shows as text.
func cell(s string) string {
	if s != "" && strings.ContainsRune("=+-@\t\r", rune(s[0])) {
		return "'" + s
	}
	return s
}

// statementPage is how many entries a statement reads at a time.
const statementPage = 500

func (s *Store) Statement(ctx context.Context, acc Account, since, until time.Time) iter.Seq2[StatementLine, error] {
	return func(yield func(StatementLine, error) bool) {
		fail := func(err error) {
			yield(StatementLine{}, fmt.Errorf("statement: %w", err))
		}

		tx, err := s.reports.BeginTx(ctx, snapshot)
		if err != nil {
			fail(err)
			return
		}
		defer tx.Rollback(ctx)

		q := s.q.WithTx(tx)
		balance, err := q.BalanceBefore(ctx, walletdb.BalanceBeforeParams{
			AccountID: acc.ID,
			Before:    since,
		})
		if err != nil {
			fail(err)
			return
		}

		page := walletdb.StatementPageParams{
			AccountID: acc.ID,
			AfterAt:   since,
			Until:     until,
			PageSize:  statementPage,
		}
		for {
			entries, err := q.StatementPage(ctx, page)
			if err != nil {
				fail(err)
				return
			}
			for _, e := range entries {
				amount := e.Amount
				if e.Direction != acc.NormalBalance {
					amount = -amount
				}
				balance += amount
				line := StatementLine{
					PostedAt:      e.CreatedAt,
					TransactionID: e.TransactionID,
					Description:   e.Description,
					Amount:        amount,
					Balance:       balance,
					Currency:      acc.Currency,
				}
				if !yield(line, nil) {
					return // the caller stopped
				}
				page.AfterAt = e.CreatedAt
				page.AfterID = e.ID // the next page starts after this entry
			}
			if len(entries) < statementPage {
				return
			}
		}
	}
}

func (s *Service) Statement(ctx context.Context, id uuid.UUID, first, last time.Time) (iter.Seq2[StatementLine, error], error) {
	w, err := s.Wallet(ctx, id)
	if err != nil {
		return nil, err
	}
	return s.store.Statement(ctx, w, first, last.AddDate(0, 0, 1)), nil
}

// Returns every ledger account's debits and credits before a moment, with a total per currency
func (s *Store) TrialBalance(ctx context.Context, before time.Time) ([]walletdb.TrialBalanceRow, error) {
	lines, err := walletdb.New(s.reports).TrialBalance(ctx, before)
	if err != nil {
		return nil, fmt.Errorf("trial balance: %w", err)
	}
	return lines, nil
}

// Trial balance before a moment: for us, never for customers
func (s *Service) TrialBalance(ctx context.Context, last time.Time) ([]walletdb.TrialBalanceRow, error) {
	return s.store.TrialBalance(ctx, last)
}
