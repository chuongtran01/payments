package webhook_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chuongtran01/payments/internal/platform/events"
	"github.com/chuongtran01/payments/internal/platform/kafkax"
	"github.com/chuongtran01/payments/internal/platform/postgres"
	"github.com/chuongtran01/payments/internal/transfer/transferevents"
	"github.com/chuongtran01/payments/internal/webhook"
	"github.com/chuongtran01/payments/internal/webhook/signature"
	"github.com/chuongtran01/payments/internal/webhook/webhookdb"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// fanOutRig is a topic, a fan-out reading it as its own group, and a user with an endpoint.
type fanOutRig struct {
	pool     *pgxpool.Pool
	q        *webhookdb.Queries
	producer *kgo.Client
	topic    string
	group    string
	user     uuid.UUID
	endpoint uuid.UUID
	woken    atomic.Int32
}

func newFanOutRig(t *testing.T, partitions int32) *fanOutRig {
	t.Helper()
	pool, err := postgres.NewPool(t.Context(), postgresURL, 4)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pool.Close)
	logger := slog.New(slog.DiscardHandler)
	producer, err := kafkax.NewClient(brokers, "test-producer", logger)
	if err != nil {
		t.Fatalf("producer: %v", err)
	}
	t.Cleanup(producer.Close)

	r := &fanOutRig{pool: pool, q: webhookdb.New(pool), producer: producer,
		topic: "test.fanout." + uuid.NewString(), group: "test-fanout-" + uuid.NewString(), user: uuid.New()}
	if err := kafkax.EnsureTopic(t.Context(), producer, kafkax.Topic{Name: r.topic, Partitions: partitions, Replicas: 1}); err != nil {
		t.Fatalf("topic: %v", err)
	}
	endpoint, err := r.q.CreateEndpoint(t.Context(), webhookdb.CreateEndpointParams{
		ID: uuid.New(), UserID: r.user, URL: "https://example.com/hook",
		EventTypes: webhook.EventTypes, Secret: signature.NewSecret(),
	})
	if err != nil {
		t.Fatalf("create endpoint: %v", err)
	}
	r.endpoint = endpoint.ID
	return r
}

// start runs a fan-out until the test ends. Its group reads from the start of
// the topic, so no event produced before it joins is missed.
func (r *fanOutRig) start(t *testing.T, backoff time.Duration) {
	t.Helper()
	opts := append(webhook.ConsumerOpts(r.group, r.topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	cl, err := kafkax.NewClient(brokers, "test-fanout", slog.New(slog.DiscardHandler), opts...)
	if err != nil {
		t.Fatalf("consumer: %v", err)
	}
	f := webhook.NewFanOut(r.q, func() { r.woken.Add(1) }, slog.New(slog.DiscardHandler))
	f.Backoff = backoff
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := f.Consume(ctx, cl); err != nil {
			t.Errorf("consume: %v", err)
		}
	})
	t.Cleanup(func() { cancel(); wg.Wait(); cl.Close() })
}

func (r *fanOutRig) produce(t *testing.T, value []byte) {
	t.Helper()
	if err := r.producer.ProduceSync(t.Context(), &kgo.Record{Topic: r.topic, Value: value}).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}
}

func (r *fanOutRig) event(t *testing.T, id, user uuid.UUID) []byte {
	t.Helper()
	data, _ := json.Marshal(transferevents.Transfer{ID: uuid.New(), UserID: user, Amount: 1500, Currency: "USD", State: "completed"})
	b, err := json.Marshal(events.Event{ID: id, Type: transferevents.Completed, AggregateID: uuid.New(), OccurredAt: time.Now(), Data: data})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// committed is the sum of the group's committed offsets: the events it's done with.
func (r *fanOutRig) committed(t *testing.T) int64 {
	t.Helper()
	offsets, err := kadm.NewClient(r.producer).FetchOffsets(t.Context(), r.group)
	if err != nil {
		return 0 // the group may not exist yet
	}
	var n int64
	offsets.Each(func(o kadm.OffsetResponse) { n += o.At })
	return n
}

func (r *fanOutRig) deliveries(t *testing.T) int {
	t.Helper()
	log, err := r.q.ListDeliveries(t.Context(), webhookdb.ListDeliveriesParams{UserID: r.user, EndpointID: r.endpoint})
	if err != nil {
		t.Fatalf("deliveries: %v", err)
	}
	return len(log)
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); !ok(); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// Each event becomes one delivery per endpoint that wants it. A repeat writes
// nothing, an event for someone else none, and one that isn't JSON is skipped,
// not retried for ever.
func TestFanOut(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test")
	}
	r := newFanOutRig(t, 3)
	id := uuid.New()
	r.produce(t, []byte("not json"))
	r.produce(t, r.event(t, id, r.user))
	r.produce(t, r.event(t, id, r.user)) // the relay sent it twice
	r.produce(t, r.event(t, uuid.New(), uuid.New()))
	r.start(t, 10*time.Millisecond)

	waitFor(t, "all 4 events committed", func() bool { return r.committed(t) == 4 })
	if n := r.deliveries(t); n != 1 {
		t.Errorf("%d deliveries, want 1", n)
	}
	if r.woken.Load() == 0 {
		t.Error("the worker was never woken")
	}
}

// While the database fails, the event isn't committed, nor skipped: it's
// retried until it works.
func TestFanOutRetriesInPlace(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test")
	}
	r := newFanOutRig(t, 1)
	exec := func(sql string) {
		t.Helper()
		if _, err := r.pool.Exec(context.Background(), sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	exec(`ALTER TABLE webhook_deliveries RENAME TO webhook_deliveries_away`)
	restored := false
	t.Cleanup(func() {
		if !restored {
			exec(`ALTER TABLE webhook_deliveries_away RENAME TO webhook_deliveries`)
		}
	})

	r.produce(t, r.event(t, uuid.New(), r.user))
	r.produce(t, r.event(t, uuid.New(), r.user))
	r.start(t, 50*time.Millisecond)
	time.Sleep(2 * time.Second) // many failed tries
	if n := r.committed(t); n != 0 {
		t.Fatalf("committed %d events while the database was failing, want 0", n)
	}

	exec(`ALTER TABLE webhook_deliveries_away RENAME TO webhook_deliveries`)
	restored = true
	waitFor(t, "both events committed", func() bool { return r.committed(t) == 2 })
	if n := r.deliveries(t); n != 2 {
		t.Errorf("%d deliveries, want 2", n)
	}
}
