package walletevents

import (
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const Stream = "WALLET"

const (
	WalletCreated      = "wallet.wallet.created.v1"
	DepositedCompleted = "wallet.deposit.completed.v1"
	TransferCompleted  = "wallet.transfer.completed.v1"
)

// Subject is the subject events of type t are published on, like
// wallet.events.transfer.completed.v1. Consumers can filter on parts of it.
func Subject(t string) string {
	return "wallet.events." + strings.TrimPrefix(t, "wallet.")
}

// StreamConfig is the WALLET stream, kept on replicas servers.
func StreamConfig(replicas int) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:        Stream,
		Description: "Everything that happens to wallets",
		Subjects:    []string{"wallet.events.>"},
		Storage:     jetstream.FileStorage,
		Replicas:    replicas,
		// Events stay for 30 days, read or not, so a new consumer can replay
		// history, and a broken one can catch up after a fix.
		Retention: jetstream.LimitsPolicy,
		MaxAge:    30 * 24 * time.Hour,
		MaxBytes:  1 << 30,
		Discard:   jetstream.DiscardOld,
		// A message with a Nats-Msg-Id seen in the last ten minutes is
		// acknowledged, and dropped: publishing twice stores it once.
		Duplicates: 10 * time.Minute,
	}
}
