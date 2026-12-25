package transfer

import (
	"context"
	"log/slog"
	"time"

	walletv1 "github.com/chuongtran01/payments/gen/wallet/v1"
	"github.com/chuongtran01/payments/internal/fx"
	"github.com/chuongtran01/payments/internal/transfer/risk"
)

// Screener decides whether a transfer may go ahead
type Screener interface {
	Screen(ctx context.Context, t Transfer) (risk.Assessment, error)
}

type RiskScreener struct {
	engine   *risk.Engine
	velocity *risk.Velocity
	wallets  walletv1.HoldServiceClient
	store    *Store
	rates    fx.Provider
	logger   *slog.Logger
}

func NewRiskScreener(engine *risk.Engine, velocity *risk.Velocity, wallets walletv1.HoldServiceClient, store *Store, rates fx.Provider, logger *slog.Logger) *RiskScreener {
	return &RiskScreener{
		engine:   engine,
		velocity: velocity,
		wallets:  wallets,
		store:    store,
		rates:    rates,
		logger:   logger,
	}
}

func (s *RiskScreener) Screen(ctx context.Context, t Transfer) (risk.Assessment, error) {
	amount, err := s.InDollars(ctx, t)
	if err != nil {
		return risk.Assessment{}, err
	}
	resp, err := s.wallets.DescribeWallet(ctx, &walletv1.DescribeWalletRequest{
		WalletId: t.To.String(),
	})
	if err != nil {
		return risk.Assessment{}, rejection(err)
	}
	paid, err := s.store.PaidBefore(ctx, t.UserID, t.To)
	if err != nil {
		return risk.Assessment{}, err
	}

	signals := risk.Signals{
		Amount:         amount,
		ReceiverFrozen: resp.Wallet.Frozen,
		ReceiverAge:    time.Since(resp.GetWallet().GetCreateTime().AsTime()),
		PaidBefore:     paid,
	}
	signals.Recent, err = s.velocity.Record(ctx, t.UserID, t.ID, amount)
	if err != nil {
		// Never fail open with money, and never let a cache outage stop every payment: without Redis, the rules send it to review
		s.logger.WarnContext(ctx, "velocity unavailable", "transfer", t.ID, "err", err)
		signals.RecentUnknown = true
	}
	return s.engine.Evaluate(signals), nil
}

// Transfer amount in US cents, rounded up: our limits are in USD
func (s *RiskScreener) InDollars(ctx context.Context, t Transfer) (int64, error) {
	if t.Currency == "USD" {
		return t.Amount, nil
	}

	rate, err := s.rates.Rate(ctx, t.Currency, "USD")
	if err != nil {
		return 0, err
	}
	return fx.Convert(t.Amount, t.Currency, "USD", rate, fx.Up)
}
