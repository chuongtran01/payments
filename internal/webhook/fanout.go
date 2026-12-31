package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/chuongtran01/payments/internal/platform/events"
	"github.com/chuongtran01/payments/internal/platform/kafkax"
	"github.com/chuongtran01/payments/internal/platform/telemetry"
	"github.com/chuongtran01/payments/internal/transfer/transferevents"
	"github.com/chuongtran01/payments/internal/webhook/webhookdb"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
)

var tracer = otel.Tracer("github.com/chuongtran01/payments/internal/webhook")

type Payload struct {
	ID        uuid.UUID       `json:"id"`
	Type      string          `json:"type"`
	CreatedAt time.Time       `json:"created_at"`
	Data      json.RawMessage `json:"data"`
}

var errUndecodable = errors.New("undecodable event")

// Group is the fan-out's consumer group: the webhook service's replicas share
// it, and split the topic's partitions between them.
const Group = "webhook-fanout"

// ConsumerOpts are the client options the fan-out needs, to read topic as
// group. A new group starts at the end, with the next event: a new endpoint
// gets no events from before it existed.
func ConsumerOpts(group, topic string) []kgo.Opt {
	return []kgo.Opt{
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
		kgo.DisableAutoCommit(), // we commit what we've handled, never before
		kgo.BlockRebalanceOnPoll(),
	}
}

// FanOut turns transfer events into deliveries, one for each endpoint that wants them.
type FanOut struct {
	q      *webhookdb.Queries
	wake   func()
	logger *slog.Logger
	// Backoff is the wait after a failed batch, before reading the event again.
	Backoff time.Duration
}

func NewFanOut(q *webhookdb.Queries, wake func(), logger *slog.Logger) *FanOut {
	return &FanOut{
		q:       q,
		wake:    wake,
		logger:  logger,
		Backoff: 5 * time.Second,
	}
}

// Consume reads events with cl, made with ConsumerOpts, until ctx ends.
//
// A failure can only be the database's, and it fails every event alike: so
// an event that fails isn't set aside for later, it's retried in place, and
// its partition waits. The batch stops there; what was handled is committed,
// and the client is rewound to the first event not handled. Rebalances are
// allowed between tries, so the group isn't held up while the database is down.
func (f *FanOut) Consume(ctx context.Context, cl *kgo.Client) error {
	defer cl.AllowRebalance() // or Close waits forever to leave the group

	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			f.logger.WarnContext(ctx, "fetch failed", "topic", topic, "partition", partition, "err", err)
		})

		var handled []*kgo.Record
		rewind := map[string]map[int32]kgo.EpochOffset{}
		var failed error
		woke := false
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			for _, r := range p.Records {
				if failed == nil && ctx.Err() == nil {
					var n int64
					if n, failed = f.handle(ctx, r); failed == nil {
						handled = append(handled, r)
						woke = woke || n > 0
						continue
					}
				}
				// Not handled: the partition goes back to it, and the rest of the
				// batch waits for the next poll.
				if rewind[p.Topic] == nil {
					rewind[p.Topic] = map[int32]kgo.EpochOffset{}
				}
				rewind[p.Topic][p.Partition] = kgo.EpochOffset{Epoch: r.LeaderEpoch, Offset: r.Offset}
				return
			}
		})
		if woke {
			f.wake()
		}

		// Commit what was handled, even when shutting down: with a context of its own.
		if len(handled) > 0 {
			commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			if err := cl.CommitRecords(commitCtx, handled...); err != nil {
				f.logger.WarnContext(ctx, "commit failed: these events will be fanned out again", "err", err)
			}
			cancel()
		}
		if len(rewind) > 0 {
			cl.SetOffsets(rewind)
		}
		cl.AllowRebalance()

		if failed != nil {
			f.logger.WarnContext(ctx, "fan out failed, retrying", "err", failed, "in", f.Backoff)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(f.Backoff):
			}
		}
	}
}

// handle fans out one event. An event that will never decode is logged and
// counts as handled: it would fail for ever.
func (f *FanOut) handle(ctx context.Context, r *kgo.Record) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	ctx, span := tracer.Start(
		telemetry.Extract(ctx, kafkax.HeaderCarrier{Headers: &r.Headers}),
		"fan out "+r.Topic,
		trace.WithSpanKind(trace.SpanKindConsumer),
	)
	defer span.End()

	n, err := f.fanOut(ctx, r.Value)
	if errors.Is(err, errUndecodable) {
		f.logger.ErrorContext(ctx, "dropping event", "partition", r.Partition, "offset", r.Offset, "err", err)
		return 0, nil
	}
	return n, err
}

// fanOut writes deliveries for one event. The same event, read again, finds its deliveries already there, writes nothing.
func (f *FanOut) fanOut(ctx context.Context, data []byte) (int64, error) {
	var evt events.Event
	var t transferevents.Transfer
	if err := json.Unmarshal(data, &evt); err != nil {
		return 0, fmt.Errorf("%w: %w", errUndecodable, err)
	}
	if err := json.Unmarshal(evt.Data, &t); err != nil {
		return 0, fmt.Errorf("%w: %s: %w", errUndecodable, evt.Type, err)
	}

	payload, err := json.Marshal(Payload{
		ID:        evt.ID,
		Type:      evt.Type,
		CreatedAt: evt.OccurredAt,
		Data:      evt.Data,
	})
	if err != nil {
		return 0, err
	}

	return f.q.FanOut(ctx, webhookdb.FanOutParams{
		EventID:   evt.ID,
		UserID:    t.UserID,
		EventType: evt.Type,
		Payload:   payload,
	})
}
