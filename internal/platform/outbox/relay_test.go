package outbox_test

import (
	"context"
	"crypto/rand"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/chuongtran01/payments/internal/platform/kafkax"
	"github.com/chuongtran01/payments/internal/platform/natsx"
	"github.com/chuongtran01/payments/internal/platform/outbox"
	"github.com/chuongtran01/payments/internal/platform/postgres"
	"github.com/chuongtran01/payments/internal/platform/telemetry"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/trace"
)

// newOutbox returns a pool of one connection, with an outbox of its own: a
// temporary table, like the wallet's, that only this connection sees, and
// that hides the real one. The relay sees our events, and no one else's.
func newOutbox(t *testing.T) *pgxpool.Pool {
	t.Helper()
	if testing.Short() {
		t.Skip("integration test")
	}
	pool, err := postgres.NewPool(t.Context(), postgresURL, 1)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pool.Close)
	_, err = pool.Exec(t.Context(), `CREATE TEMPORARY TABLE outbox (LIKE public.outbox INCLUDING ALL)`)
	if err != nil {
		t.Fatalf("create outbox: %v", err)
	}
	return pool
}

// newStream creates a stream for this test alone, on subjects no one else uses.
func newStream(t *testing.T) (jetstream.JetStream, jetstream.Stream, string) {
	t.Helper()
	if testing.Short() {
		t.Skip("integration test")
	}
	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	name := "TEST_" + rand.Text()
	stream, err := js.CreateStream(t.Context(), jetstream.StreamConfig{
		Name:       name,
		Subjects:   []string{name + ".>"},
		Storage:    jetstream.MemoryStorage,
		Duplicates: time.Minute,
	})
	if err != nil {
		t.Fatalf("create stream: %v", err)
	}
	t.Cleanup(func() { js.DeleteStream(context.Background(), name) })
	return js, stream, name
}

// newTopic creates a Kafka topic for this test alone, and returns a client
// for it.
func newTopic(t *testing.T) (*kgo.Client, string) {
	t.Helper()
	if testing.Short() {
		t.Skip("integration test")
	}
	cl, err := kafkax.NewClient(brokers, "test", slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("kafka: %v", err)
	}
	t.Cleanup(cl.Close)
	topic := "test." + rand.Text()
	if err := kafkax.EnsureTopic(t.Context(), cl, kafkax.Topic{Name: topic, Partitions: 3, Replicas: 1}); err != nil {
		t.Fatalf("create topic: %v", err)
	}
	return cl, topic
}

// readTopic reads the first n records of topic, failing if they don't come.
func readTopic(t *testing.T, topic string, n int) []*kgo.Record {
	t.Helper()
	cl, err := kafkax.NewClient(brokers, "test", slog.New(slog.DiscardHandler),
		kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatalf("kafka: %v", err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	var records []*kgo.Record
	for len(records) < n {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("read %d records of %d from %s", len(records), n, topic)
		}
		fetches.EachRecord(func(r *kgo.Record) { records = append(records, r) })
	}
	return records
}

// header is a record's header called key, or "".
func header(r *kgo.Record, key string) string {
	return kafkax.HeaderCarrier{Headers: &r.Headers}.Get(key)
}

// envelope is an event, written the way package events writes them.
func envelope(id, wallet uuid.UUID, n int) string {
	return fmt.Sprintf(`{"id": %q, "type": "wallet.test.happened.v1", "aggregate_id": %q, "data": {"n": %d}}`, id, wallet, n)
}

func TestRelay(t *testing.T) {
	t.Parallel()
	pool := newOutbox(t)
	js, stream, prefix := newStream(t)
	kafka, topic := newTopic(t)
	// Three events about one wallet, written the way a service writes them.
	wallet := uuid.New()
	var ids []uuid.UUID
	for i := range 3 {
		id := uuid.New()
		ids = append(ids, id)
		subject := fmt.Sprintf("%s.test.%d", prefix, i)
		_, err := pool.Exec(t.Context(),
			`INSERT INTO outbox (event_id, subject, payload) VALUES ($1, $2, $3)`, id, subject, envelope(id, wallet, i))
		if err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	relay := outbox.NewRelay(pool, js, kafka, topic, slog.New(slog.DiscardHandler))
	relay.BatchSize = 2
	publish := func(want int) {
		t.Helper()
		n, err := relay.PublishBatch(t.Context())
		if err != nil || n != want {
			t.Fatalf("PublishBatch = %d, %v; want %d", n, err, want)
		}
	}
	// Two batches publish all three, in order, and a third finds nothing.
	publish(2)
	publish(1)
	publish(0)
	expectStream(t, stream, ids)
	expectTopic(t, readTopic(t, topic, 3), wallet, ids)
	// A crash after publishing, before marking: every event looks new again.
	if _, err := pool.Exec(t.Context(), `UPDATE outbox SET published_at = NULL`); err != nil {
		t.Fatalf("unmark: %v", err)
	}
	publish(2)
	publish(1)
	// JetStream recognised every Nats-Msg-Id: still three messages, not six.
	expectStream(t, stream, ids)
	// Kafka has no such check: six records, the last three repeats of the
	// first, with the same event-id. Consumers skip an event-id they've seen.
	records := readTopic(t, topic, 6)
	expectTopic(t, records[:3], wallet, ids)
	expectTopic(t, records[3:], wallet, ids)
}

// An event Kafka didn't take stays unpublished, and goes out again later:
// even though JetStream took it.
func TestRelayNeedsKafka(t *testing.T) {
	t.Parallel()
	pool := newOutbox(t)
	js, _, prefix := newStream(t)
	// Nothing listens on port 1.
	down, err := kafkax.NewClient([]string{"127.0.0.1:1"}, "test", slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("kafka: %v", err)
	}
	defer down.Close()
	id := uuid.New()
	if _, err := pool.Exec(t.Context(), `INSERT INTO outbox (event_id, subject, payload) VALUES ($1, $2, $3)`,
		id, prefix+".test", envelope(id, uuid.New(), 0)); err != nil {
		t.Fatalf("insert: %v", err)
	}
	relay := outbox.NewRelay(pool, js, down, "test.down", slog.New(slog.DiscardHandler))
	relay.PublishTimeout = time.Second // gives up, instead of waiting for a broker forever
	if n, err := relay.PublishBatch(t.Context()); n != 0 || err == nil {
		t.Fatalf("PublishBatch = %d, %v; want 0 and an error", n, err)
	}
	var unpublished int
	if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM outbox WHERE published_at IS NULL`).Scan(&unpublished); err != nil {
		t.Fatalf("count: %v", err)
	}
	if unpublished != 1 {
		t.Errorf("%d events unpublished, want 1", unpublished)
	}
}

// The trace an event was written in goes on in its message's headers, with
// tracing off, as in every test: the context travels all the same.
func TestRelayContinuesTrace(t *testing.T) {
	t.Parallel()
	pool := newOutbox(t)
	js, stream, prefix := newStream(t)
	kafka, topic := newTopic(t)
	if _, err := telemetry.Setup(t.Context(), telemetry.Options{}); err != nil {
		t.Fatalf("telemetry: %v", err)
	}
	// The span of the request that wrote the event.
	written := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{0x4b, 0xf9, 0x2f, 0x35},
		SpanID:     trace.SpanID{0x00, 0xf0, 0x67},
		TraceFlags: trace.FlagsSampled,
	})
	carrier := telemetry.Carry(trace.ContextWithSpanContext(t.Context(), written))
	_, err := pool.Exec(t.Context(), `INSERT INTO outbox (event_id, subject, payload, trace_context)
		VALUES ($1, $2, '{}', $3)`, uuid.New(), prefix+".test", carrier)
	if err != nil {
		t.Fatalf("insert: %v", err)
	}
	relay := outbox.NewRelay(pool, js, kafka, topic, slog.New(slog.DiscardHandler))
	if n, err := relay.PublishBatch(t.Context()); n != 1 || err != nil {
		t.Fatalf("PublishBatch = %d, %v; want 1, nil", n, err)
	}
	msg, err := stream.GetMsg(t.Context(), 1)
	if err != nil {
		t.Fatalf("get message: %v", err)
	}
	ctx := telemetry.Extract(t.Context(), natsx.HeaderCarrier{Header: msg.Header})
	if got := trace.SpanContextFromContext(ctx).TraceID(); got != written.TraceID() {
		t.Errorf("message's trace ID is %s, want %s", got, written.TraceID())
	}
	rec := readTopic(t, topic, 1)[0]
	ctx = telemetry.Extract(t.Context(), kafkax.HeaderCarrier{Headers: &rec.Headers})
	if got := trace.SpanContextFromContext(ctx).TraceID(); got != written.TraceID() {
		t.Errorf("record's trace ID is %s, want %s", got, written.TraceID())
	}
	// '{}' isn't an event envelope: it still goes out, with no key.
	if rec.Key != nil {
		t.Errorf("key = %q, want none", rec.Key)
	}
}

// expectStream checks that the stream holds exactly the events ids, in order.
func expectStream(t *testing.T, stream jetstream.Stream, ids []uuid.UUID) {
	t.Helper()
	info, err := stream.Info(t.Context())
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	if got := info.State.Msgs; got != uint64(len(ids)) {
		t.Fatalf("stream has %d messages, want %d", got, len(ids))
	}
	for i, id := range ids {
		msg, err := stream.GetMsg(t.Context(), uint64(i+1))
		if err != nil {
			t.Fatalf("get message %d: %v", i+1, err)
		}
		if got := msg.Header.Get(jetstream.MsgIDHeader); got != id.String() {
			t.Errorf("message %d has Nats-Msg-Id %s, want %s", i+1, got, id)
		}
	}
}

// expectTopic checks that records are the events ids, in order, each keyed by
// the wallet it's about, so all in one partition, with its type.
func expectTopic(t *testing.T, records []*kgo.Record, wallet uuid.UUID, ids []uuid.UUID) {
	t.Helper()
	if len(records) != len(ids) {
		t.Fatalf("%d records, want %d", len(records), len(ids))
	}
	for i, r := range records {
		if got := header(r, "event-id"); got != ids[i].String() {
			t.Errorf("record %d has event-id %s, want %s", i, got, ids[i])
		}
		if string(r.Key) != wallet.String() {
			t.Errorf("record %d key = %q, want the wallet %s", i, r.Key, wallet)
		}
		if r.Partition != records[0].Partition {
			t.Errorf("record %d in partition %d, the first in %d", i, r.Partition, records[0].Partition)
		}
		if got := header(r, "event-type"); got != "wallet.test.happened.v1" {
			t.Errorf("record %d event-type = %q", i, got)
		}
	}
}
