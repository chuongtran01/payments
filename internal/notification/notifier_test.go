package notification_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chuongtran01/payments/internal/notification"
	"github.com/chuongtran01/payments/internal/notification/notificationdb"
	"github.com/chuongtran01/payments/internal/platform/events"
	"github.com/chuongtran01/payments/internal/platform/kafkax"
	"github.com/chuongtran01/payments/internal/platform/postgres"
	"github.com/chuongtran01/payments/internal/transfer/transferevents"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
)

// fakeSender keeps what it sends. fail holds its first answers, before it
// starts working. first is when it was first asked to send.
type fakeSender struct {
	mu    sync.Mutex
	sent  []notification.Message
	fail  []error
	first time.Time
}

func (s *fakeSender) Send(_ context.Context, m notification.Message) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.first.IsZero() {
		s.first = time.Now()
	}
	if len(s.fail) > 0 {
		err := s.fail[0]
		s.fail = s.fail[1:]
		return err
	}
	s.sent = append(s.sent, m)
	return nil
}
func (s *fakeSender) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.sent)
}

// users knows everyone, at example.com.
type users struct{}

func (users) Email(_ context.Context, id uuid.UUID) (string, error) {
	return id.String() + "@example.com", nil
}

// newNotifier gives a test its own tables, like the saga's tests: temporary
// copies, on a pool of one connection.
func newNotifier(t *testing.T, sender *fakeSender) (*notification.Notifier, *notification.Store) {
	t.Helper()
	if testing.Short() {
		t.Skip("integration test")
	}
	pool, err := postgres.NewPool(t.Context(), postgresURL, 1)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pool.Close)
	for _, table := range []string{"notifications", "dead_letters"} {
		sql := fmt.Sprintf(`CREATE TEMPORARY TABLE %s (LIKE public.%[1]s INCLUDING ALL)`, table)
		if _, err := pool.Exec(t.Context(), sql); err != nil {
			t.Fatalf("create %s: %v", table, err)
		}
	}
	store := notification.NewStore(pool)
	n := notification.NewNotifier(store, users{}, sender, slog.New(slog.DiscardHandler))
	n.Backoff = time.Millisecond
	return n, store
}

// sent is a completed transfer of $15, as the transfer service publishes it.
func sent(t *testing.T) events.Event {
	t.Helper()
	evt, err := events.New(transferevents.Completed, uuid.New(), transferevents.Transfer{
		ID: uuid.New(), UserID: uuid.New(), Amount: 1500, Currency: "USD", State: "completed",
	})
	if err != nil {
		t.Fatalf("event: %v", err)
	}
	return evt
}
func TestNotifyOnce(t *testing.T) {
	t.Parallel()
	// The first try fails: it must leave no trace, or the retry would skip.
	sender := &fakeSender{fail: []error{errors.New("smtp: connection refused")}}
	n, _ := newNotifier(t, sender)
	evt := sent(t)
	if err := n.Notify(t.Context(), evt); err == nil {
		t.Fatal("Notify with a broken sender: err = nil")
	}
	// Then the same event, delivered three more times.
	for range 3 {
		if err := n.Notify(t.Context(), evt); err != nil {
			t.Fatalf("Notify: %v", err)
		}
	}
	if got := sender.count(); got != 1 {
		t.Fatalf("sent %d emails, want 1", got)
	}
	if m := sender.sent[0]; m.Subject != "You sent 15.00 USD" || m.EventID != evt.ID {
		t.Errorf("sent %q about %s, want \"You sent 15.00 USD\" about %s", m.Subject, m.EventID, evt.ID)
	}
}

// newProducer is a Kafka client for a test to make topics and produce with.
func newProducer(t *testing.T) *kgo.Client {
	t.Helper()
	producer, err := kafkax.NewClient(brokers, "test-producer", slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("producer: %v", err)
	}
	t.Cleanup(producer.Close)
	return producer
}

// newTopic makes a topic of one partition, for this test alone.
func newTopic(t *testing.T, cl *kgo.Client, prefix string) string {
	t.Helper()
	topic := prefix + rand.Text()
	if err := kafkax.EnsureTopic(t.Context(), cl, kafkax.Topic{Name: topic, Partitions: 1, Replicas: 1}); err != nil {
		t.Fatalf("topic: %v", err)
	}
	return topic
}

// consume makes a topic, a retry topic and a group for this test alone, and
// starts n's consumer on them. It returns a function that produces an event.
func consume(t *testing.T, n *notification.Notifier) func(events.Event) {
	t.Helper()
	if testing.Short() {
		t.Skip("integration test")
	}
	logger := slog.New(slog.DiscardHandler)
	producer := newProducer(t)
	topic := newTopic(t, producer, "test.notification.")
	n.RetryTopic = newTopic(t, producer, "test.notification.retry.")

	// From the start of the topic: the group may join after the event is produced.
	opts := append(notification.ConsumerOpts("test-"+rand.Text(), topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	cl, err := kafkax.NewClient(brokers, "test-notification", logger, opts...)
	if err != nil {
		t.Fatalf("consumer: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := n.Consume(ctx, cl); err != nil {
			t.Errorf("consume: %v", err)
		}
	})
	t.Cleanup(func() { cancel(); wg.Wait(); cl.Close() })

	return func(evt events.Event) {
		data, _ := json.Marshal(evt)
		r := &kgo.Record{Topic: topic, Value: data}
		r.Headers = []kgo.RecordHeader{{Key: "event-type", Value: []byte(evt.Type)}}
		if err := producer.ProduceSync(t.Context(), r).FirstErr(); err != nil {
			t.Fatalf("produce: %v", err)
		}
	}
}

func TestConsume(t *testing.T) {
	t.Parallel()
	down := errors.New("smtp: connection refused")
	noSuchMailbox := notification.Permanent(errors.New("550 no such mailbox"))
	tests := []struct {
		name  string
		fail  []error
		dead  int  // after how many deliveries it's a dead letter: 0 for never
		retry bool // whether it goes to the retry topic
	}{
		{"sends", nil, 0, false},
		{"retries in place until it works", []error{down, down}, 0, false},
		{"dead letter at once when permanent", []error{noSuchMailbox}, 1, false},
		{"retry topic after three deliveries", []error{down, down, down}, 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			sender := &fakeSender{fail: tt.fail}
			n, store := newNotifier(t, sender)
			produce := consume(t, n)
			evt := sent(t)
			produced := time.Now()
			produce(evt)

			if tt.retry {
				r := firstRecord(t, n.RetryTopic)
				checkRetryRecord(t, r, evt, n.MaxAttempts, produced.Add(n.RetryDelay))
				if dead, err := store.DeadLetters(t.Context()); sender.count() != 0 || len(dead) != 0 || err != nil {
					t.Errorf("sent %d, %d dead letters, %v; want neither, for now", sender.count(), len(dead), err)
				}
				return
			}

			var dead []notification.DeadLetter
			for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
				var err error
				if dead, err = store.DeadLetters(t.Context()); err != nil {
					t.Fatalf("dead letters: %v", err)
				}
				if sender.count() > 0 || len(dead) > 0 {
					break
				}
			}
			if tt.dead == 0 {
				if sender.count() != 1 || len(dead) != 0 {
					t.Fatalf("sent %d, %d dead letters; want 1 sent, none dead", sender.count(), len(dead))
				}
				return
			}
			if sender.count() != 0 || len(dead) != 1 || dead[0].Deliveries != int32(tt.dead) {
				t.Fatalf("sent %d, dead letters %+v; want a dead letter after %d deliveries",
					sender.count(), dead, tt.dead)
			}
			if d := dead[0]; d.EventType != transferevents.Completed || d.Offset != 0 {
				t.Errorf("dead letter is %q at offset %d, want %q at 0", d.EventType, d.Offset, transferevents.Completed)
			}
			// The mail server is fixed: a replay sends it, once.
			if r, err := n.Replay(t.Context()); r != 1 || err != nil || sender.count() != 1 {
				t.Errorf("Replay = %d, %v, and %d sent; want 1, nil, and 1 sent", r, err, sender.count())
			}
		})
	}
}

// firstRecord waits for the first record on topic, and returns it.
func firstRecord(t *testing.T, topic string) *kgo.Record {
	t.Helper()
	cl, err := kafkax.NewClient(brokers, "test-reader", slog.New(slog.DiscardHandler),
		kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatalf("reader: %v", err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("nothing on %s", topic)
		}
		if records := fetches.Records(); len(records) > 0 {
			return records[0]
		}
	}
}

// checkRetryRecord checks r is evt, as the retry topic takes it: after failed
// tries, from offset 0 of a test topic, due no sooner than due.
func checkRetryRecord(t *testing.T, r *kgo.Record, evt events.Event, failed int, due time.Time) {
	t.Helper()
	var got events.Event
	if err := json.Unmarshal(r.Value, &got); err != nil || got.ID != evt.ID {
		t.Errorf("retry record is event %s (%v), want %s", got.ID, err, evt.ID)
	}
	h := kafkax.HeaderCarrier{Headers: &r.Headers}
	if got := h.Get("event-type"); got != evt.Type {
		t.Errorf("event-type = %q, want %q", got, evt.Type)
	}
	if got := h.Get("attempt"); got != strconv.Itoa(failed) {
		t.Errorf("attempt = %q, want %d", got, failed)
	}
	if o := h.Get("origin"); !strings.HasPrefix(o, "test.notification.") || !strings.HasSuffix(o, "/0/0") {
		t.Errorf("origin = %q, want the test topic's partition 0, offset 0", o)
	}
	if h.Get("error") == "" {
		t.Error("error header is empty, want why it failed")
	}
	at, err := time.Parse(time.RFC3339Nano, h.Get("due-at"))
	if err != nil || at.Before(due) || at.After(due.Add(30*time.Second)) {
		t.Errorf("due-at = %q (%v), want soon after %v", h.Get("due-at"), err, due)
	}
}

// Kafka numbers records per partition: two dead letters at the same offset of
// different partitions are different events, and both are kept.
func TestDeadLettersPerPartition(t *testing.T) {
	t.Parallel()
	_, store := newNotifier(t, &fakeSender{})
	for partition := range int32(2) {
		err := store.DeadLetter(t.Context(), notificationdb.InsertDeadLetterParams{
			Topic: "transfer.events", Partition: partition, Offset: 7, EventType: transferevents.Completed,
			Payload: []byte("{}"), Error: "550 no such mailbox", Deliveries: 1,
		})
		if err != nil {
			t.Fatalf("dead letter in partition %d: %v", partition, err)
		}
	}
	dead, err := store.DeadLetters(t.Context())
	if err != nil || len(dead) != 2 {
		t.Fatalf("dead letters = %d, %v; want 2", len(dead), err)
	}
}
