package notification

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/chuongtran01/payments/internal/notification/notificationdb"
	"github.com/chuongtran01/payments/internal/platform/kafkax"
	"github.com/chuongtran01/payments/internal/platform/logging"
	"github.com/chuongtran01/payments/internal/platform/telemetry"
	"github.com/chuongtran01/payments/internal/transfer/transferevents"
	"github.com/chuongtran01/payments/internal/wallet/walletevents"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

var tracer = otel.Tracer("github.com/chuongtran01/payments/internal/notification")

// deadLetters should stay at zero. When it moves, someone should look.
var deadLetters = promauto.NewCounter(prometheus.CounterOpts{
	Name: "notification_dead_letters_total",
	Help: "Messages we gave up on, and wrote to the dead letters table.",
})

// handleTimeout bounds handling one event: looking up the user, and sending.
const handleTimeout = 15 * time.Second

// Group is the notification service's consumer group: its replicas share it,
// and split the topics' partitions between them.
const Group = "notification"

// Topics are what Group reads. They're made by the services that publish to
// them, not by us. Wallet events we have no email for are skipped.
var Topics = []string{transferevents.Topic, walletevents.Topic}

// ConsumerOpts are the client options Consume needs, to read topics as group.
// A new group starts at the end, with the next event.
func ConsumerOpts(group string, topics ...string) []kgo.Opt {
	return []kgo.Opt{
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topics...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
		kgo.DisableAutoCommit(), // we commit what we've handled, never before
		kgo.BlockRebalanceOnPoll(),
	}
}

// position is where a record is: the same record, read again, has the same one.
type position struct {
	topic     string
	partition int32
	offset    int64
}

// Consume reads events with cl, made with ConsumerOpts, until ctx ends. It
// skips event types it sends no email for.
//
// An event that fails is tried again in place, after a growing wait, and its
// partition waits meanwhile: the batch stops there, commits what was handled,
// and rewinds each partition to its first event not handled. After
// MaxAttempts, it goes to the retry topic, for ConsumeRetries, and the
// partition goes on; if the error is permanent, it's kept as a dead letter at
// once. Either way it's committed once that's done. If even that fails, Kafka
// or the database is down: it's tried again, as long as it takes.
func (n *Notifier) Consume(ctx context.Context, cl *kgo.Client) error {
	defer cl.AllowRebalance() // or Close waits forever to leave the group

	// The record that's failing, and how many times it has been tried. Only
	// one fails at a time: the batch stops at it.
	var stuck position
	var attempts int
	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			n.logger.WarnContext(ctx, "fetch failed", "topic", topic, "partition", partition, "err", err)
		})

		var handled []*kgo.Record
		rewind := map[string]map[int32]kgo.EpochOffset{}
		var failed error
		fetches.EachPartition(func(ftp kgo.FetchTopicPartition) {
			for _, r := range ftp.Records {
				if failed == nil && ctx.Err() == nil {
					at := position{r.Topic, r.Partition, r.Offset}
					attempt := 1
					if at == stuck {
						attempt = attempts + 1
					}
					err := n.handle(r, attempt)
					if _, permanent := errors.AsType[*PermanentError](err); permanent {
						err = n.deadLetter(ctx, r, attempt, err)
					} else if err != nil && attempt >= n.MaxAttempts {
						err = n.sendToRetry(ctx, cl, r, attempt, err)
					}
					if err == nil {
						// Sent, on the retry topic, or kept as a dead letter:
						// done with it here either way.
						handled = append(handled, r)
						continue
					}
					failed = err
					stuck, attempts = at, attempt
				}
				// Not handled, because it failed or one before it did: the
				// partition goes back to it, and the rest waits for the next poll.
				if rewind[ftp.Topic] == nil {
					rewind[ftp.Topic] = make(map[int32]kgo.EpochOffset)
				}
				rewind[ftp.Topic][ftp.Partition] = kgo.EpochOffset{
					Epoch:  r.LeaderEpoch,
					Offset: r.Offset,
				}
				return
			}
		})

		// Commit what was handled, even when shutting down: with a context of its own.
		if len(handled) > 0 {
			commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			if err := cl.CommitRecords(commitCtx, handled...); err != nil {
				n.logger.WarnContext(ctx, "commit failed: these events will be read again", "err", err)
			}
			cancel()
		}
		if len(rewind) > 0 {
			cl.SetOffsets(rewind)
		}
		cl.AllowRebalance()

		if failed == nil {
			continue
		}
		delay := n.backoff(uint64(attempts))
		n.logger.WarnContext(ctx, "notification failed, retrying",
			"topic", stuck.topic, "partition", stuck.partition, "offset", stuck.offset,
			"attempt", attempts, "in", delay, "err", failed)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(delay):
		}
	}
}

// handle processes one event, the attempt-th time it's tried.
func (n *Notifier) handle(r *kgo.Record, attempt int) error {
	ctx, cancel := context.WithTimeout(context.Background(), handleTimeout)
	defer cancel()

	ctx = logging.With(ctx, slog.String("topic", r.Topic), slog.Int("partition", int(r.Partition)),
		slog.Int64("offset", r.Offset), slog.Int("attempt", attempt))

	ctx, span := tracer.Start(
		telemetry.Extract(ctx, kafkax.HeaderCarrier{Headers: &r.Headers}),
		"process "+r.Topic,
		trace.WithSpanKind(trace.SpanKindConsumer),
	)
	defer span.End()

	if err := n.process(ctx, r.Value); err != nil {
		span.SetStatus(codes.Error, err.Error())
		return err
	}
	return nil
}

// deadLetter keeps r, as it arrived, with why it failed after attempts tries.
func (n *Notifier) deadLetter(ctx context.Context, r *kgo.Record, attempts int, cause error) error {
	err := n.store.DeadLetter(ctx, notificationdb.InsertDeadLetterParams{
		Topic:      r.Topic,
		Partition:  r.Partition,
		Offset:     r.Offset,
		EventType:  kafkax.HeaderCarrier{Headers: &r.Headers}.Get("event-type"),
		Payload:    r.Value,
		Error:      cause.Error(),
		Deliveries: int32(attempts),
	})
	if err != nil {
		// Not kept: it isn't committed either, so it's tried again.
		n.logger.ErrorContext(ctx, "keep dead letter", "err", err)
		return err
	}
	n.logger.ErrorContext(ctx, "notification failed for good: dead letter",
		"topic", r.Topic, "partition", r.Partition, "offset", r.Offset, "attempts", attempts, "err", cause)
	deadLetters.Inc()
	return nil
}

func (n *Notifier) backoff(delivery uint64) time.Duration {
	d := min(n.Backoff<<min(delivery-1, 16), time.Minute)
	return (d/2 + rand.N(d/2+1)).Round(time.Millisecond)
}

func (n *Notifier) Replay(ctx context.Context) (int, error) {
	letters, err := n.store.DeadLetters(ctx)
	if err != nil {
		return 0, fmt.Errorf("dead letters: %w", err)
	}
	replayed := 0
	for _, d := range letters {
		ctx := logging.With(ctx, slog.String("topic", d.Topic), slog.Int("partition", int(d.Partition)), slog.Int64("offset", d.Offset))
		if err := n.process(ctx, d.Payload); err != nil {
			n.logger.WarnContext(ctx, "replay failed, keeping it", "err", err)
			continue
		}
		if err := n.store.Replayed(ctx, d); err != nil {
			return replayed, err
		}
		replayed++
	}
	return replayed, nil
}
