package kafkax_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/chuongtran01/payments/internal/platform/kafkax"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func newClient(t *testing.T, opts ...kgo.Opt) *kgo.Client {
	t.Helper()
	if testing.Short() {
		t.Skip("integration test")
	}
	cl, err := kafkax.NewClient(brokers, "test", slog.New(slog.DiscardHandler), opts...)
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	t.Cleanup(cl.Close)
	return cl
}

// topicName is a new topic's name, so tests running at once never share one.
func topicName() string { return "test." + uuid.NewString() }

func TestPing(t *testing.T) {
	t.Parallel()
	if err := kafkax.Ping(newClient(t))(t.Context()); err != nil {
		t.Errorf("ping: %v", err)
	}
	// Nothing listens on port 1: the check fails instead of waiting forever.
	cl, err := kafkax.NewClient([]string{"127.0.0.1:1"}, "test", slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := kafkax.Ping(cl)(ctx); err == nil {
		t.Error("ping with no broker: err = nil, want an error")
	}
}

// retention reads a topic's retention.ms, as the broker has it.
func retention(t *testing.T, cl *kgo.Client, topic string) string {
	t.Helper()
	configs, err := kadm.NewClient(cl).DescribeTopicConfigs(t.Context(), topic)
	if err != nil {
		t.Fatalf("describe configs: %v", err)
	}
	c, err := configs.On(topic, nil)
	if err != nil {
		t.Fatalf("describe configs: %v", err)
	}
	for _, kv := range c.Configs {
		if kv.Key == "retention.ms" {
			return kv.MaybeValue()
		}
	}
	return ""
}

// expectRetention waits for topic's retention.ms to be want. A config change
// is eventually consistent: the controller takes it, and each broker applies
// it to the metadata it answers from a moment later.
func expectRetention(t *testing.T, cl *kgo.Client, topic, want, what string) {
	t.Helper()
	var got string
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if got = retention(t, cl, topic); got == want {
			return
		}
	}
	t.Errorf("retention.ms = %q, want %s (%s)", got, want, what)
}

func TestEnsureTopic(t *testing.T) {
	t.Parallel()
	cl := newClient(t)
	topic := kafkax.Topic{Name: topicName(), Partitions: 3, Replicas: 1, Retention: 24 * time.Hour}
	// Every instance of a service calls it at startup: twice is fine.
	for range 2 {
		if err := kafkax.EnsureTopic(t.Context(), cl, topic); err != nil {
			t.Fatalf("ensure: %v", err)
		}
	}
	// A new topic reaches the broker's metadata a moment after it's created,
	// like a config change: wait for it, as a consumer would.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := kafkax.WaitForTopic(ctx, cl, topic.Name); err != nil {
		t.Fatalf("wait for topic: %v", err)
	}
	details, err := kadm.NewClient(cl).ListTopics(t.Context(), topic.Name)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if got := len(details[topic.Name].Partitions); got != 3 {
		t.Errorf("partitions = %d, want 3", got)
	}
	expectRetention(t, cl, topic.Name, "86400000", "a day")
	// A changed retention rolls out with the next start.
	topic.Retention = 48 * time.Hour
	if err := kafkax.EnsureTopic(t.Context(), cl, topic); err != nil {
		t.Fatalf("ensure again: %v", err)
	}
	expectRetention(t, cl, topic.Name, "172800000", "two days")
}

func TestWaitForTopic(t *testing.T) {
	t.Parallel()
	cl := newClient(t)
	topic := kafkax.Topic{Name: topicName(), Partitions: 1, Replicas: 1}

	// A topic nobody creates: it waits until its context ends.
	ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
	defer cancel()
	if err := kafkax.WaitForTopic(ctx, cl, topic.Name); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wait for a missing topic: err = %v, want %v", err, context.DeadlineExceeded)
	}

	// Created a moment after it starts waiting, as by a service that starts later.
	go func() {
		time.Sleep(time.Second)
		if err := kafkax.EnsureTopic(context.Background(), cl, topic); err != nil {
			t.Errorf("ensure: %v", err)
		}
	}()
	ctx, cancel = context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	if err := kafkax.WaitForTopic(ctx, cl, topic.Name); err != nil {
		t.Errorf("wait: %v", err)
	}
}

func TestHeaderCarrier(t *testing.T) {
	t.Parallel()
	headers := []kgo.RecordHeader{{Key: "event-id", Value: []byte("e1")}}
	c := kafkax.HeaderCarrier{Headers: &headers}
	c.Set("traceparent", "00-aaa-bbb-01")
	c.Set("traceparent", "00-ccc-ddd-01") // replaces, never adds a second
	if got := c.Get("traceparent"); got != "00-ccc-ddd-01" {
		t.Errorf("traceparent = %q, want the second value", got)
	}
	if got := c.Keys(); !slices.Equal(got, []string{"event-id", "traceparent"}) {
		t.Errorf("keys = %v, want [event-id traceparent]", got)
	}
	if got := c.Get("missing"); got != "" {
		t.Errorf("missing header = %q, want empty", got)
	}
}

// The key decides the partition. Ten wallets send five events each, one
// wallet after another: each wallet's events land in one partition, and come
// back in the order sent, with their headers; and the wallets between them
// use more than one partition. Without keys, the first half could pass by luck.
func TestRecordsRoundTrip(t *testing.T) {
	t.Parallel()
	topic := kafkax.Topic{Name: topicName(), Partitions: 3, Replicas: 1}
	producer := newClient(t)
	if err := kafkax.EnsureTopic(t.Context(), producer, topic); err != nil {
		t.Fatalf("ensure: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	const wallets, events = 10, 5
	var sent []*kgo.Record
	for n := range events {
		for w := range wallets {
			r := &kgo.Record{
				Topic: topic.Name,
				Key:   fmt.Appendf(nil, "wallet-%d", w),
				Value: fmt.Appendf(nil, "event-%d", n),
			}
			kafkax.HeaderCarrier{Headers: &r.Headers}.Set("event-id", fmt.Sprintf("%d-%d", w, n))
			sent = append(sent, r)
		}
	}
	if err := producer.ProduceSync(ctx, sent...).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}

	consumer := newClient(t, kgo.ConsumeTopics(topic.Name), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	byKey := make(map[string][]*kgo.Record)
	for got := 0; got < len(sent); {
		fetches := consumer.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			t.Fatalf("got %d records of %d: %v", got, len(sent), err)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			byKey[string(r.Key)] = append(byKey[string(r.Key)], r)
			got++
		})
	}

	partitions := make(map[int32]bool)
	for w := range wallets {
		key := fmt.Sprintf("wallet-%d", w)
		records := byKey[key]
		if len(records) != events {
			t.Fatalf("%s: %d records, want %d", key, len(records), events)
		}
		partitions[records[0].Partition] = true
		for n, r := range records {
			if r.Partition != records[0].Partition {
				t.Errorf("%s: event %d in partition %d, the first in %d: one key, one partition", key, n, r.Partition, records[0].Partition)
			}
			if want := fmt.Sprintf("event-%d", n); string(r.Value) != want {
				t.Errorf("%s: read %q in position %d, want %q: in the order sent", key, r.Value, n, want)
			}
			if got, want := (kafkax.HeaderCarrier{Headers: &r.Headers}).Get("event-id"), fmt.Sprintf("%d-%d", w, n); got != want {
				t.Errorf("%s: event-id = %q, want %q", key, got, want)
			}
		}
	}
	t.Logf("%d wallets over %d of %d partitions", wallets, len(partitions), topic.Partitions)
	if len(partitions) < 2 {
		t.Errorf("every wallet in one partition: the key should spread them")
	}
}

func TestParseBrokers(t *testing.T) {
	t.Parallel()
	got, err := kafkax.ParseBrokers(" kafka-0:9092, kafka-1:9092,,")
	if err != nil || !slices.Equal(got, []string{"kafka-0:9092", "kafka-1:9092"}) {
		t.Errorf("ParseBrokers = %v, %v; want [kafka-0:9092 kafka-1:9092]", got, err)
	}
	if _, err := kafkax.ParseBrokers(" , "); err == nil {
		t.Error("ParseBrokers of no brokers: err = nil, want an error")
	}
}
