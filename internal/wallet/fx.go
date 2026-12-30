package wallet

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/chuongtran01/payments/internal/fx"
	"github.com/chuongtran01/payments/internal/platform/apperr"
	"github.com/chuongtran01/payments/internal/wallet/walletdb"
	"github.com/chuongtran01/payments/internal/wallet/walletevents"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const (
	FXAccount     = "fx"
	FXFeesAccount = "fx_fees"
)

type FXQuote = walletdb.FXQuote

var (
	ErrQuoteNotFound = fmt.Errorf("quote %w", apperr.ErrNotFound)
	ErrQuoteExpired  = apperr.NewRule("quote_expired", "quote expired: ask for a new one")
	ErrQuoteUsed     = apperr.NewRule("quote_used", "quote was already used")
	ErrNoWallet      = apperr.NewRule("wallet_required", "open a wallet in that currency first")
)

type FX struct {
	Rates    fx.Provider
	QuoteTTL time.Duration
	FeeBps   int64
}

func (s *Service) WithFX(cfg FX) *Service {
	c := *s
	c.fx = cfg
	return &c
}

type QuoteRequest struct {
	From       string `json:"from"`
	To         string `json:"to"`
	SellAmount int64  `json:"sell_amount"`
	BuyAmount  int64  `json:"buy_amount"`
}

func (s *Service) Quote(ctx context.Context, owner uuid.UUID, req QuoteRequest) (FXQuote, error) {
	var v apperr.ValidationError

	for field, currency := range map[string]string{
		"from": req.From,
		"to":   req.To,
	} {
		_, err := s.store.SystemAccount(ctx, FXAccount, currency)
		if errors.Is(err, ErrAccountNotFound) {
			v.Add(field, "unsupported currency")
		} else if err != nil {
			return FXQuote{}, err
		}
	}

	if req.From == req.To {
		v.Add("to", "must be a different currency")
	}

	sell, buy := req.SellAmount, req.BuyAmount
	if (sell == 0) == (buy == 0) {
		v.Add("sell_amount", "set either sell_amount or buy_amount")
	}

	for field, n := range map[string]int64{
		"sell_amount": sell,
		"buy_amount":  buy,
	} {
		if n < 0 || n > MaxAmount {
			v.Add(field, fmt.Sprintf("must be between 1 and %d", MaxAmount))
		}
	}

	if err := v.Err(); err != nil {
		return FXQuote{}, err
	}

	rate, err := s.fx.Rates.Rate(ctx, req.From, req.To)
	if err != nil {
		return FXQuote{}, fmt.Errorf("rate for %s/%s: %w", req.From, req.To, err)
	}

	// What customer gets rounded down, and what they pay rounds up: the fraction of a cent in between is never ours to give away
	if sell > 0 {
		buy, err = fx.Convert(sell, req.From, req.To, rate, fx.Down)
	} else {
		sell, err = fx.Cost(buy, req.From, req.To, rate)
	}
	if err != nil {
		return FXQuote{}, err
	}

	switch {
	case buy == 0:
		v.Add("sell_amount", "too small to buy anything")
	case sell > MaxAmount:
		v.Add("buy_amount", fmt.Sprintf("would cost more than %d", MaxAmount))
	}
	if err := v.Err(); err != nil {
		return FXQuote{}, err
	}

	return s.store.CreateQuote(ctx, walletdb.CreateQuoteParams{
		ID:           uuid.New(),
		OwnerID:      owner,
		SellCurrency: req.From,
		BuyCurrency:  req.To,
		SellAmount:   sell,
		BuyAmount:    buy,
		Fee:          fx.Fee(sell, s.fx.FeeBps),
		Rate:         rate,
		TtlSeconds:   s.fx.QuoteTTL.Seconds(),
	})
}

func (s *Service) Convert(ctx context.Context, owner, id uuid.UUID) (FXQuote, error) {
	return s.store.Convert(ctx, owner, id)
}

func (s *Store) CreateQuote(ctx context.Context, p walletdb.CreateQuoteParams) (FXQuote, error) {
	quote, err := s.q.CreateQuote(ctx, p)
	if err != nil {
		return FXQuote{}, fmt.Errorf("create quote: %w", err)
	}
	return quote, nil
}

func (s *Store) Convert(ctx context.Context, owner, id uuid.UUID) (FXQuote, error) {
	var used FXQuote
	err := s.inTx(ctx, func(q *walletdb.Queries) error {
		quote, err := q.LockQuote(ctx, walletdb.LockQuoteParams{
			ID:      id,
			OwnerID: owner,
		})
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			return ErrQuoteNotFound
		case err != nil:
			return fmt.Errorf("lock quote %s: %w", id, err)
		case quote.TransactionID != nil:
			return fmt.Errorf("quote %s: %w", id, ErrQuoteUsed)
		case quote.Expired:
			return fmt.Errorf("quote %s: %w", id, ErrQuoteExpired)
		}

		sell, buy := quote.SellCurrency, quote.BuyCurrency
		from, err := ownWallet(ctx, q, owner, sell)
		if err != nil {
			return err
		}
		to, err := ownWallet(ctx, q, owner, buy)
		if err != nil {
			return err
		}
		if err := lockInOrder(ctx, q, from.ID, to.ID); err != nil {
			return err
		}

		b, err := q.GetAccountBalance(ctx, from.ID)
		if err != nil {
			return fmt.Errorf("get balance %s: %w", from.ID, err)
		}

		if b.Balance < quote.SellAmount+quote.Fee {
			return fmt.Errorf("wallet %s: %w", from.ID, ErrInsufficientFunds)
		}

		fxSell, err := systemAccount(ctx, q, FXAccount, sell)
		if err != nil {
			return err
		}

		fxBuy, err := systemAccount(ctx, q, FXAccount, buy)
		if err != nil {
			return err
		}

		fees, err := systemAccount(ctx, q, FXFeesAccount, sell)
		if err != nil {
			return err
		}

		postings := []Posting{
			{AccountID: from.ID, Direction: Debit, Amount: quote.SellAmount, Currency: sell},
			{AccountID: fxSell.ID, Direction: Credit, Amount: quote.SellAmount, Currency: sell},
			{AccountID: fxBuy.ID, Direction: Debit, Amount: quote.BuyAmount, Currency: buy},
			{AccountID: to.ID, Direction: Credit, Amount: quote.BuyAmount, Currency: buy},
		}

		if quote.Fee > 0 {
			postings = append(postings,
				Posting{AccountID: from.ID, Direction: Debit, Amount: quote.Fee, Currency: sell},
				Posting{AccountID: fees.ID, Direction: Credit, Amount: quote.Fee, Currency: sell},
			)
		}

		posted, err := insertTransaction(ctx, q, NewTransaction{
			Description: "fx conversion",
			Postings:    postings,
		})
		if err != nil {
			return err
		}

		used, err = q.UseQuote(ctx, walletdb.UseQuoteParams{
			ID:            id,
			TransactionID: &posted.ID,
		})
		if err != nil {
			return fmt.Errorf("use quote %s: %w", id, err)
		}
		return enqueue(ctx, q, walletevents.ConversionCompleted, from.ID, walletevents.Conversion{
			TransactionID: posted.ID,
			QuoteID:       id,
			From:          eventWallet(from),
			To:            eventWallet(to),
			Sold:          quote.SellAmount,
			Fee:           quote.Fee,
			Bought:        quote.BuyAmount,
			Rate:          quote.Rate,
		})
	})
	if err != nil {
		return FXQuote{}, fmt.Errorf("convert: %w", err)
	}
	return used, nil
}

func ownWallet(ctx context.Context, q *walletdb.Queries, owner uuid.UUID, currency string) (Account, error) {
	w, err := q.GetWalletByCurrency(ctx, walletdb.GetWalletByCurrencyParams{
		OwnerID:  &owner,
		Currency: currency,
	})
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return Account{}, fmt.Errorf("no %s wallet: %w", currency, ErrNoWallet)
	case err != nil:
		return Account{}, fmt.Errorf("get %s wallet: %w", currency, err)
	case w.Frozen:
		return Account{}, fmt.Errorf("wallet %s: %w", currency, ErrWalletFrozen)
	}
	return w, nil
}

func systemAccount(ctx context.Context, q *walletdb.Queries, name, currency string) (Account, error) {
	acc, err := q.GetSystemAccount(ctx, walletdb.GetSystemAccountParams{
		Name:     name,
		Currency: currency,
	})
	if err != nil {
		return Account{}, fmt.Errorf("%s account %s: %w", name, currency, err)
	}
	return acc, nil
}

// lockInOrder locks both wallets in a fixed order, lowest ID first. If one
// conversion locked A then B while another locked B then A, each would hold
// one lock and wait for the other: a deadlock. With one order for everyone,
// the second waits at the first lock holding nothing.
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
