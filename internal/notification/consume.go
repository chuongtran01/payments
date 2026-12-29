package notification

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/chuongtran01/payments/internal/notification/notificationdb"
	"github.com/chuongtran01/payments/internal/platform/logging"
	"github.com/chuongtran01/payments/internal/platform/natsx"
	"github.com/chuongtran01/payments/internal/platform/telemetry"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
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

// ackWait is how long the server waits for our answer before it delivers a message again. Handling one gets half of it.
const ackWait = 30 * time.Second

func (n *Notifier) Consume(ctx context.Context, js jetstream.JetStream, stream string, subjects ...string) (jetstream.ConsumeContext, error) {
	if err := natsx.WaitForStream(ctx, js, stream); err != nil {
		return nil, err
	}

	consumer, err := js.CreateOrUpdateConsumer(ctx, stream, jetstream.ConsumerConfig{
		Durable:        "notification",
		Description:    "tells users what happened to their money",
		FilterSubjects: subjects,
		DeliverPolicy:  jetstream.DeliverNewPolicy,
		AckPolicy:      jetstream.AckExplicitPolicy,
		AckWait:        ackWait,
		MaxDeliver:     n.MaxAttempts,
		MaxAckPending:  100, // in flight at once, across every instance
	})
	if err != nil {
		return nil, fmt.Errorf("consumer on %s: %w", stream, err)
	}
	n.logger.Info("consuming", "stream", stream, "subjects", subjects)
	return consumer.Consume(n.handle)
}

// handle processes one message, and tells the server how it went: done, try again later, or never again.
func (n *Notifier) handle(msg jetstream.Msg) {
	meta, err := msg.Metadata()
	if err != nil {
		n.logger.Error("not a jetstream message", "subject", msg.Subject(), "err", err)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), ackWait/2)
	defer cancel()

	ctx = logging.With(ctx, slog.String("stream", meta.Stream), slog.Uint64("seq", meta.Sequence.Stream), slog.Uint64("delivery", meta.NumDelivered))

	ctx, span := tracer.Start(
		telemetry.Extract(ctx, natsx.HeaderCarrier{Header: msg.Headers()}),
		"process "+msg.Subject(),
		trace.WithSpanKind(trace.SpanKindConsumer),
	)
	defer span.End()

	err = n.process(ctx, msg.Data())
	if err != nil {
		span.SetStatus(codes.Error, err.Error())
	}

	var permanent *PermanentError
	switch {
	case err == nil:
		msg.Ack() // if the ack gets lost, we see it again, and skip it
	case !errors.As(err, &permanent) && meta.NumDelivered < uint64(n.MaxAttempts):
		delay := n.backoff(meta.NumDelivered)
		n.logger.WarnContext(ctx, "notification failed, retrying", "in", delay, "err", err)
		msg.NakWithDelay(delay)
	default:
		n.logger.ErrorContext(ctx, "notification failed for good: dead letter", "err", err)
		n.deadLetter(ctx, msg, err)
	}
}

func (n *Notifier) deadLetter(ctx context.Context, msg jetstream.Msg, cause error) {
	meta, _ := msg.Metadata() // handle checked it
	err := n.store.DeadLetter(ctx, notificationdb.InsertDeadLetterParams{
		Stream:     meta.Stream,
		Seq:        int64(meta.Sequence.Stream),
		Subject:    msg.Subject(),
		Payload:    msg.Data(),
		Error:      cause.Error(),
		Deliveries: int32(meta.NumDelivered),
	})
	if err != nil {
		// Not kept: let the server deliver it again, if it still will.
		n.logger.ErrorContext(ctx, "keep dead letter", "err", err)
		msg.Nak()
		return
	}
	deadLetters.Inc()
	msg.Term()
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
		ctx := logging.With(ctx, slog.String("stream", d.Stream), slog.Int64("seq", d.Seq))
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
