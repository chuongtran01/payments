package notification_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chuongtran01/payments/internal/notification"
	"github.com/chuongtran01/payments/internal/platform/events"
	"github.com/chuongtran01/payments/internal/platform/kafkax"
	"github.com/chuongtran01/payments/internal/transfer/transferevents"
	"github.com/twmb/franz-go/pkg/kgo"
)

// origin is where the tests' events first were, before the retry topic.
const origin = "transfer.events/2/42"

// retries makes a retry topic and group for this test alone, and starts n's
// retry consumer on them. It returns the topic, and a function that puts an
// event on it, as the main consumer does after failed tries: due at due.
func retries(t *testing.T, n *notification.Notifier) (string, func(evt events.Event, failed int, due time.Time)) {
	t.Helper()
	producer := newProducer(t)
	topic := newTopic(t, producer, "test.notification.retry.")
	n.RetryTopic = topic
	n.RetryDelay = 100 * time.Millisecond
	n.RetryAttempts = 3
	consumeRetries(t, n)

	return topic, func(evt events.Event, failed int, due time.Time) {
		data, _ := json.Marshal(evt)
		r := &kgo.Record{Topic: topic, Value: data, Headers: []kgo.RecordHeader{
			{Key: "event-type", Value: []byte(evt.Type)},
			{Key: "attempt", Value: []byte(strconv.Itoa(failed))},
			{Key: "due-at", Value: []byte(due.UTC().Format(time.RFC3339Nano))},
			{Key: "error", Value: []byte("smtp: connection refused")},
			{Key: "origin", Value: []byte(origin)},
		}}
		if err := producer.ProduceSync(t.Context(), r).FirstErr(); err != nil {
			t.Fatalf("produce: %v", err)
		}
	}
}

// consumeRetries starts n's retry consumer on n.RetryTopic, in a group for
// this test alone.
func consumeRetries(t *testing.T, n *notification.Notifier) {
	t.Helper()
	cl, err := kafkax.NewClient(brokers, "test-notification-retry", slog.New(slog.DiscardHandler),
		notification.RetryConsumerOpts("test-"+rand.Text(), n.RetryTopic)...)
	if err != nil {
		t.Fatalf("consumer: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := n.ConsumeRetries(ctx, cl); err != nil {
			t.Errorf("consume retries: %v", err)
		}
	})
	t.Cleanup(func() { cancel(); wg.Wait(); cl.Close() })
}

func TestConsumeRetries(t *testing.T) {
	t.Parallel()
	down := errors.New("smtp: connection refused")
	noSuchMailbox := notification.Permanent(errors.New("550 no such mailbox"))
	tests := []struct {
		name  string
		fail  []error
		dead  bool
		tries int // on the retry topic, for a dead letter
	}{
		{"sends when due", nil, false, 0},
		{"tries again until it works", []error{down, down}, false, 0},
		{"dead letter at once when permanent", []error{noSuchMailbox}, true, 1},
		{"dead letter after the last attempt", []error{down, down, down}, true, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			sender := &fakeSender{fail: tt.fail}
			n, store := newNotifier(t, sender)
			topic, produce := retries(t, n)
			// As the main consumer leaves it: failed every try in place.
			due := time.Now().Add(500 * time.Millisecond)
			produce(sent(t), n.MaxAttempts, due)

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
			sender.mu.Lock()
			first := sender.first
			sender.mu.Unlock()
			if first.IsZero() || first.Before(due) {
				t.Errorf("first tried at %v, want at or after %v, when it's due", first, due)
			}

			if !tt.dead {
				if sender.count() != 1 || len(dead) != 0 {
					t.Fatalf("sent %d, %d dead letters; want 1 sent, none dead", sender.count(), len(dead))
				}
				return
			}
			if sender.count() != 0 || len(dead) != 1 {
				t.Fatalf("sent %d, %d dead letters; want a dead letter", sender.count(), len(dead))
			}
			d := dead[0]
			if want := int32(n.MaxAttempts + tt.tries); d.Deliveries != want {
				t.Errorf("dead letter after %d deliveries, want %d", d.Deliveries, want)
			}
			// From the retry topic, saying where the event first was: the
			// origin header survives every trip back to the topic.
			if d.Topic != topic || d.EventType != transferevents.Completed || !strings.Contains(d.Error, origin) {
				t.Errorf("dead letter is %q from %s, error %q; want %q from %s, naming %s",
					d.EventType, d.Topic, d.Error, transferevents.Completed, topic, origin)
			}
		})
	}
}

// The point of the retry topic: an event that keeps failing no longer holds up
// the one behind it in its partition, and is still sent, once, later.
func TestRetryDoesNotHoldUpThePartition(t *testing.T) {
	t.Parallel()
	// The first event fails every try in place; everything works after that.
	down := errors.New("smtp: connection refused")
	sender := &fakeSender{fail: []error{down, down, down}}
	n, store := newNotifier(t, sender)
	n.RetryDelay = 500 * time.Millisecond // before the consumers start
	produce := consume(t, n)
	consumeRetries(t, n)

	stuck, behind := sent(t), sent(t)
	produce(stuck)
	produce(behind)

	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline) && sender.count() < 2; {
		time.Sleep(10 * time.Millisecond)
	}
	sender.mu.Lock()
	defer sender.mu.Unlock()
	if len(sender.sent) != 2 {
		t.Fatalf("sent %d emails, want 2", len(sender.sent))
	}
	if got := []string{sender.sent[0].EventID.String(), sender.sent[1].EventID.String()}; got[0] != behind.ID.String() || got[1] != stuck.ID.String() {
		t.Errorf("sent %v, want %s first, then %s from the retry topic", got, behind.ID, stuck.ID)
	}
	if dead, err := store.DeadLetters(t.Context()); len(dead) != 0 || err != nil {
		t.Errorf("%d dead letters, %v; want none", len(dead), err)
	}
}
