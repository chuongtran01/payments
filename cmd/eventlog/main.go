// Command eventlog prints wallet events as they happen, for development.
package main

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/chuongtran01/payments/internal/platform/events"
	"github.com/chuongtran01/payments/internal/platform/kafkax"
	"github.com/chuongtran01/payments/internal/wallet/walletevents"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(logger); err != nil {
		logger.Error("eventlog failed", "err", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	brokers, err := kafkax.ParseBrokers(cmp.Or(os.Getenv("KAFKA_BROKERS"), "localhost:9092"))
	if err != nil {
		return err
	}

	// A consumer group lives on the brokers, under its name: they remember the
	// offset it committed in each partition, whether we're running or not. Run
	// two eventlogs and the group splits the partitions between them.
	cl, err := kafkax.NewClient(brokers, "eventlog", logger,
		kgo.ConsumerGroup("eventlog"),
		kgo.ConsumeTopics(walletevents.Topic),
		// A group with no committed offset yet starts at the first record.
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		// We commit, once records are printed: never before.
		kgo.DisableAutoCommit(),
		// No rebalance between a poll and its commit, so we never commit for
		// partitions that have just moved to another member.
		kgo.BlockRebalanceOnPoll(),
	)
	if err != nil {
		return err
	}
	defer cl.Close() // leaves the group: its partitions go to the other members at once
	// Leaving is a rebalance too: blocked after a poll until we allow it, so
	// Close would wait forever if we returned straight from PollFetches.
	defer cl.AllowRebalance()

	if err := kafkax.WaitForTopic(ctx, cl, walletevents.Topic); err != nil {
		return err
	}
	logger.Info("waiting for wallet events", "group", "eventlog", "topic", walletevents.Topic)

	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			logger.Warn("fetch failed", "topic", topic, "partition", partition, "err", err)
		})
		fetches.EachRecord(func(r *kgo.Record) {
			var evt events.Event
			if err := json.Unmarshal(r.Value, &evt); err != nil {
				// It will never decode: skip it. Its offset is committed with the
				// rest, so it isn't read again.
				logger.Error("bad event, skipping it", "partition", r.Partition, "offset", r.Offset, "err", err)
				return
			}
			fmt.Printf("p%d #%d %s %s about %s\n", r.Partition, r.Offset,
				evt.OccurredAt.Format(time.TimeOnly), evt.Type, evt.AggregateID)
		})
		// The next offset to read, in each partition polled: a restart goes on
		// from there. If we crash before this, the batch is printed again.
		if err := cl.CommitUncommittedOffsets(ctx); err != nil && ctx.Err() == nil {
			logger.Warn("commit failed: these events will be printed again", "err", err)
		}
		cl.AllowRebalance()
	}
}
