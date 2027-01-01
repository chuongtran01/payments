package notification

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/chuongtran01/payments/internal/platform/kafkax"
	"github.com/twmb/franz-go/pkg/kgo"
)

// RetryTopic holds events that failed and wait to be tried again, so the rest
// of their partition can go on. See docs/notification-retry.md. Records keep
// the original's key, so one wallet's or transfer's retries share a partition.
const RetryTopic = "notification.retry"

// RetryTopicConfig is the retry topic, kept on replicas brokers. It's ours, so
// we make it. A week covers the last retry many times over, and leaves time to
// look at what's there after an incident.
func RetryTopicConfig(replicas int16) kafkax.Topic {
	return kafkax.Topic{
		Name:       RetryTopic,
		Partitions: 3,
		Replicas:   replicas,
		Retention:  7 * 24 * time.Hour,
		MaxBytes:   1 << 28, // 256 MiB a partition: failures are few
	}
}

// RetryGroup reads the retry topic. It's a group of its own, so a client of its
// own: a Kafka client belongs to one group at most.
const RetryGroup = "notification-retry"

// RetryConsumerOpts are the client options ConsumeRetries needs, to read topic
// as group. Unlike the main group, a new retry group starts at the beginning:
// every record on the topic is an event still owed an email.
func RetryConsumerOpts(group, topic string) []kgo.Opt {
	return []kgo.Opt{
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(), // we commit what we've handled, never before
		kgo.BlockRebalanceOnPoll(),
	}
}

// A retry record is the original event, key, value and headers, plus these.
const (
	headerAttempt = "attempt" // how many times it has failed so far
	headerDueAt   = "due-at"  // when to try again, RFC 3339
	headerError   = "error"   // why it last failed
	headerOrigin  = "origin"  // where the event first was: topic/partition/offset
)

// retryStall is how long a partition waits when a failure can't even be
// recorded, on the retry topic or as a dead letter: Kafka or the database is
// down.
const retryStall = 5 * time.Second

// topicPartition is a partition of a topic.
type topicPartition struct {
	topic     string
	partition int32
}

// ConsumeRetries reads the retry topic with cl, made with RetryConsumerOpts,
// until ctx ends. cl also produces: a record that fails again goes back to
// the topic.
//
// Each record waits until it's due. Every record gets the same delay, so a
// partition is in due order, and one whose first record isn't due is paused
// until it is: the group's rebalances never wait for it. A record that fails
// with attempts left goes back to the topic, one attempt more and due later;
// on its last attempt, or if the error is permanent, it's kept as a dead
// letter. Either way it's committed only once that's done.
func (n *Notifier) ConsumeRetries(ctx context.Context, cl *kgo.Client) error {
	defer cl.AllowRebalance() // or Close waits forever to leave the group

	// Paused partitions, and when to resume each.
	paused := map[topicPartition]time.Time{}
	for {
		// Resume what's due, and poll until the next one is.
		var resume map[string][]int32
		var next time.Time
		for tp, at := range paused {
			if time.Now().Before(at) {
				if next.IsZero() || at.Before(next) {
					next = at
				}
				continue
			}
			if resume == nil {
				resume = map[string][]int32{}
			}
			resume[tp.topic] = append(resume[tp.topic], tp.partition)
			delete(paused, tp)
		}
		if resume != nil {
			cl.ResumeFetchPartitions(resume)
		}
		pollCtx, cancel := ctx, context.CancelFunc(func() {})
		if !next.IsZero() {
			pollCtx, cancel = context.WithDeadline(ctx, next)
		}
		fetches := cl.PollFetches(pollCtx)
		cancel()
		if ctx.Err() != nil {
			return nil
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			if errors.Is(err, context.DeadlineExceeded) {
				return // a paused partition is due
			}
			n.logger.WarnContext(ctx, "fetch failed", "topic", topic, "partition", partition, "err", err)
		})

		var handled []*kgo.Record
		rewind := map[string]map[int32]kgo.EpochOffset{}
		pause := map[string][]int32{}
		fetches.EachPartition(func(ftp kgo.FetchTopicPartition) {
			tp := topicPartition{ftp.Topic, ftp.Partition}
			for _, r := range ftp.Records {
				// A paused partition returns nothing new, but a fetch from
				// before the pause might: it goes back, as it is.
				if _, waiting := paused[tp]; !waiting && ctx.Err() == nil {
					until, err := n.retry(ctx, cl, r)
					if until.IsZero() {
						handled = append(handled, r)
						continue
					}
					if err != nil {
						n.logger.ErrorContext(ctx, "retry failed: its partition waits",
							"topic", r.Topic, "partition", r.Partition, "offset", r.Offset, "in", retryStall, "err", err)
					}
					paused[tp] = until
					pause[ftp.Topic] = append(pause[ftp.Topic], ftp.Partition)
				}
				// Not handled: the partition goes back to it.
				if rewind[ftp.Topic] == nil {
					rewind[ftp.Topic] = make(map[int32]kgo.EpochOffset)
				}
				rewind[ftp.Topic][ftp.Partition] = kgo.EpochOffset{Epoch: r.LeaderEpoch, Offset: r.Offset}
				return
			}
		})

		// Commit what was handled, even when shutting down: with a context of its own.
		if len(handled) > 0 {
			commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			if err := cl.CommitRecords(commitCtx, handled...); err != nil {
				n.logger.WarnContext(ctx, "commit failed: these retries will be read again", "err", err)
			}
			cancel()
		}
		if len(rewind) > 0 {
			cl.SetOffsets(rewind)
		}
		if len(pause) > 0 {
			cl.PauseFetchPartitions(pause)
		}
		cl.AllowRebalance()
	}
}

// retry tries r again, if it's due. It returns the zero time once done with r:
// sent, back on the retry topic, or kept as a dead letter. Otherwise it returns
// when to look at r again: when it's due, or, with the error, after retryStall
// if its failure couldn't be recorded.
func (n *Notifier) retry(ctx context.Context, cl *kgo.Client, r *kgo.Record) (time.Time, error) {
	h := kafkax.HeaderCarrier{Headers: &r.Headers}
	failed, attemptErr := strconv.Atoi(h.Get(headerAttempt))
	due, dueErr := time.Parse(time.RFC3339Nano, h.Get(headerDueAt))
	if err := errors.Join(attemptErr, dueErr); err != nil {
		return n.giveUp(ctx, r, failed, fmt.Errorf("unreadable retry record: %w", err))
	}
	if time.Now().Before(due) {
		return due, nil
	}

	try := failed + 1
	err := n.handle(r, try)
	if err == nil {
		return time.Time{}, nil
	}
	if _, permanent := errors.AsType[*PermanentError](err); permanent || try >= n.MaxAttempts+n.RetryAttempts {
		return n.giveUp(ctx, r, try, err)
	}

	if err := n.sendToRetry(ctx, cl, r, try, err); err != nil {
		return time.Now().Add(retryStall), err
	}
	return time.Time{}, nil
}

// sendToRetry puts r on the retry topic after failed tries, due RetryDelay
// from now. It's called before r is committed: a crash in between handles the
// event twice, which the notifications table absorbs, but never loses it.
func (n *Notifier) sendToRetry(ctx context.Context, cl *kgo.Client, r *kgo.Record, failed int, cause error) error {
	next := time.Now().Add(n.RetryDelay)
	produceCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err := cl.ProduceSync(produceCtx, retryRecord(n.RetryTopic, r, failed, next, cause)).FirstErr(); err != nil {
		return fmt.Errorf("send to %s: %w", n.RetryTopic, err)
	}
	n.logger.WarnContext(ctx, "notification failed, retrying later",
		"origin", origin(r), "attempt", failed, "at", next.Format(time.RFC3339), "err", cause)
	return nil
}

// giveUp keeps r as a dead letter after attempts tries, saying where the event
// first was.
func (n *Notifier) giveUp(ctx context.Context, r *kgo.Record, attempts int, cause error) (time.Time, error) {
	if err := n.deadLetter(ctx, r, attempts, fmt.Errorf("%w (first at %s)", cause, origin(r))); err != nil {
		return time.Now().Add(retryStall), err
	}
	return time.Time{}, nil
}

// retryRecord is r, for topic, after failing failed times: to be tried again
// at due.
func retryRecord(topic string, r *kgo.Record, failed int, due time.Time, cause error) *kgo.Record {
	// A copy of the headers: Set changes the list it's given.
	out := &kgo.Record{Topic: topic, Key: r.Key, Value: r.Value, Headers: slices.Clone(r.Headers)}
	h := kafkax.HeaderCarrier{Headers: &out.Headers}
	h.Set(headerOrigin, origin(r))
	h.Set(headerAttempt, strconv.Itoa(failed))
	h.Set(headerDueAt, due.UTC().Format(time.RFC3339Nano))
	h.Set(headerError, cause.Error())
	return out
}

// origin is where r's event first was: its origin header on a retry record,
// or r itself.
func origin(r *kgo.Record) string {
	if o := (kafkax.HeaderCarrier{Headers: &r.Headers}).Get(headerOrigin); o != "" {
		return o
	}
	return fmt.Sprintf("%s/%d/%d", r.Topic, r.Partition, r.Offset)
}
