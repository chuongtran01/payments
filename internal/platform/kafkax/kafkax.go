// Package kafkax holds what every service needs to use Kafka: a client, a
// readiness check, topics created at startup, and trace context in headers.
package kafkax

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// NewClient returns a client for the brokers, which both produces and
// consumes. The brokers are only seeds: the client asks one for the cluster's
// layout, then talks to each partition's leader directly, and reconnects by
// itself. name shows up in the brokers' logs, so we can tell who's who.
//
// A record is acknowledged once every in-sync copy has it (acks=all), and the
// producer is idempotent: a record resent after a timeout is stored once.
// Both are franz-go's defaults; they're spelled out because events about
// money rely on them. Consumers add their own options, such as their group.
func NewClient(brokers []string, name string, logger *slog.Logger, opts ...kgo.Opt) (*kgo.Client, error) {
	opts = append([]kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.ClientID(name),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.WithLogger(logAdapter{logger}),
	}, opts...)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("kafka: client for %v: %w", brokers, err)
	}
	return cl, nil
}

// ParseBrokers reads a list of brokers from config, like
// "kafka-0:9092,kafka-1:9092". Two or three are enough as seeds, however big
// the cluster: the client learns the rest from them.
func ParseBrokers(s string) ([]string, error) {
	var brokers []string
	for b := range strings.SplitSeq(s, ",") {
		if b = strings.TrimSpace(b); b != "" {
			brokers = append(brokers, b)
		}
	}
	if len(brokers) == 0 {
		return nil, errors.New("no brokers: want host:port, comma-separated")
	}
	return brokers, nil
}

// Ping is the readiness check. A Kafka client opens connections when it
// needs them, so there's no "connected" flag to read: it asks a broker for
// the cluster's metadata, and fails if none answers.
func Ping(cl *kgo.Client) func(context.Context) error {
	return func(ctx context.Context) error {
		if err := cl.Ping(ctx); err != nil {
			return fmt.Errorf("kafka: %w", err)
		}
		return nil
	}
}

// Topic is a topic as we want it.
type Topic struct {
	Name string
	// Partitions sets how many consumers of a group can work at once. It can
	// grow but never shrink, and growing it moves which partition a key lands
	// in, so a wallet's events lose their order for a while: pick it up front.
	Partitions int32
	// Replicas is how many brokers keep a copy of each partition.
	Replicas int16
	// Records are deleted once older than Retention, or when a partition
	// passes MaxBytes, read or not. Zero means Kafka's default.
	Retention time.Duration
	MaxBytes  int64
}

func (t Topic) configs() map[string]*string {
	c := map[string]*string{"cleanup.policy": new("delete")}
	if t.Retention > 0 {
		c["retention.ms"] = new(strconv.FormatInt(t.Retention.Milliseconds(), 10))
	}
	if t.MaxBytes > 0 {
		c["retention.bytes"] = new(strconv.FormatInt(t.MaxBytes, 10))
	}
	return c
}

// EnsureTopic creates the topic, or brings an existing one's retention up to
// t. Every instance of a service can call it at startup, any number of times.
// It never changes the partition count: fewer than t asks for is logged, and
// left for a person to decide.
func EnsureTopic(ctx context.Context, cl *kgo.Client, t Topic) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	admin := kadm.NewClient(cl)

	created, err := admin.CreateTopic(ctx, t.Partitions, t.Replicas, t.configs(), t.Name)
	if err == nil {
		err = created.Err
	}
	switch {
	case err == nil:
		slog.InfoContext(ctx, "topic created", "topic", t.Name, "partitions", t.Partitions, "replicas", t.Replicas)
		return nil
	case !errors.Is(err, kerr.TopicAlreadyExists):
		return fmt.Errorf("kafka: create topic %s: %w", t.Name, err)
	}

	// It exists: set its retention, and check its partitions.
	var alter []kadm.AlterConfig
	for name, value := range t.configs() {
		alter = append(alter, kadm.AlterConfig{Op: kadm.SetConfig, Name: name, Value: value})
	}
	altered, err := admin.AlterTopicConfigs(ctx, alter, t.Name)
	if err == nil {
		_, err = altered.On(t.Name, nil)
	}
	if err != nil {
		return fmt.Errorf("kafka: configure topic %s: %w", t.Name, err)
	}
	details, err := admin.ListTopics(ctx, t.Name)
	if err != nil {
		return fmt.Errorf("kafka: describe topic %s: %w", t.Name, err)
	}
	if have := int32(len(details[t.Name].Partitions)); have != t.Partitions {
		slog.WarnContext(ctx, "topic has a different number of partitions", "topic", t.Name, "have", have, "want", t.Partitions)
	}
	slog.InfoContext(ctx, "topic ready", "topic", t.Name)
	return nil
}

// WaitForTopic waits until the topic exists. The service that publishes to it
// creates it when it starts, and in Kubernetes, services start in no
// particular order. It gives up when ctx is done.
func WaitForTopic(ctx context.Context, cl *kgo.Client, name string) error {
	admin := kadm.NewClient(cl)
	for {
		details, err := admin.ListTopics(ctx, name)
		if err == nil {
			err = details[name].Err
			if err == nil && len(details[name].Partitions) == 0 {
				err = kerr.UnknownTopicOrPartition // listed, but not created yet
			}
		}
		if !errors.Is(err, kerr.UnknownTopicOrPartition) {
			return err // nil: it's there
		}
		slog.InfoContext(ctx, "waiting for topic", "topic", name)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// HeaderCarrier lets OpenTelemetry read and write a record's headers. Kafka
// headers are a list, not a map, and may repeat a key: Get reads the first,
// Set replaces every copy.
type HeaderCarrier struct{ Headers *[]kgo.RecordHeader }

func (c HeaderCarrier) Get(key string) string {
	for _, h := range *c.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func (c HeaderCarrier) Set(key, value string) {
	kept := (*c.Headers)[:0]
	for _, h := range *c.Headers {
		if h.Key != key {
			kept = append(kept, h)
		}
	}
	*c.Headers = append(kept, kgo.RecordHeader{Key: key, Value: []byte(value)})
}

func (c HeaderCarrier) Keys() []string {
	keys := make([]string, len(*c.Headers))
	for i, h := range *c.Headers {
		keys[i] = h.Key
	}
	return keys
}

// logAdapter sends franz-go's warnings and errors to our logger. Its info and
// debug lines, every connection opened, stay out.
type logAdapter struct{ logger *slog.Logger }

func (l logAdapter) Level() kgo.LogLevel { return kgo.LogLevelWarn }

func (l logAdapter) Log(level kgo.LogLevel, msg string, keyvals ...any) {
	lvl := slog.LevelWarn
	if level == kgo.LogLevelError {
		lvl = slog.LevelError
	}
	l.logger.Log(context.Background(), lvl, "kafka: "+msg, keyvals...)
}
