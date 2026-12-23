package webhook

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"github.com/chuongtran01/payments/internal/webhook/signature"
	"github.com/chuongtran01/payments/internal/webhook/webhookdb"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var Schedule = []time.Duration{
	5 * time.Second,
	5 * time.Minute,
	30 * time.Minute,
	2 * time.Hour,
	5 * time.Hour,
	10 * time.Hour,
	10 * time.Hour,
}

var attempts = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "webhook_attempts_total",
	Help: "Webhook delivery attempts, by what happened next: succeeded, pending or failed",
}, []string{"status"})

const batchSize = 20

type Worker struct {
	q        *webhookdb.Queries
	client   *http.Client
	logger   *slog.Logger
	Schedule []time.Duration
	wake     chan struct{}
}

func NewWorker(q *webhookdb.Queries, client *http.Client, logger *slog.Logger) *Worker {
	return &Worker{
		q:        q,
		logger:   logger,
		Schedule: Schedule,
		wake:     make(chan struct{}, 1),
		client:   client,
	}
}

// Wake makes worker look for due deliveries now
func (w *Worker) Wake() {
	select {
	case w.wake <- struct{}{}:
	default: // a wake-up is already waiting
	}
}

func (w *Worker) Run(ctx context.Context) {
	w.logger.Info("webhook worker started", "schedule", w.Schedule)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()

	for {
		n, err := w.DeliverDue(ctx)
		if err != nil && ctx.Err() == nil {
			w.logger.Warn("deliver webhooks", "err", err)
		}
		if n == batchSize {
			continue // there may be more, right now
		}
		select {
		case <-ctx.Done():
			return
		case <-w.wake:
		case <-tick.C:
		}
	}
}

// DeliverDue claims the deliveries that are due, sends them all at once, and returns how many there were
func (w *Worker) DeliverDue(ctx context.Context) (int, error) {
	due, err := w.q.ClaimDue(ctx, batchSize)
	if err != nil {
		return 0, fmt.Errorf("claim deliveries: %w", err)
	}

	// A claimed batch is sent, and written down, even while we shut down: otherwise it waits for its lease to run out
	ctx = context.WithoutCancel(ctx)
	var wg sync.WaitGroup
	for _, d := range due {
		wg.Go(func() { w.deliver(ctx, d) })
	}
	wg.Wait()
	return len(due), nil
}

// Makes one attemp, and records it: done, retry later, or give up.
func (w *Worker) deliver(ctx context.Context, d webhookdb.ClaimDueRow) {
	start := time.Now()

	status, err := w.send(ctx, d)
	attempt := webhookdb.RecordAttemptParams{
		ID:             d.ID,
		State:          "succeeded",
		LastStatus:     int32(status),
		LastResponseMs: int32(time.Since(start).Milliseconds()),
	}
	log := w.logger.With("delivery", d.ID, "attemp", d.Attempts+1, "status", status)
	if err != nil {
		attempt.LastError = err.Error()
		attempt.State, attempt.RetryInSeconds = w.retry(int(d.Attempts) + 1)
		log.Warn("webhook failed", "state", attempt.State, "retry_in_s", attempt.RetryInSeconds, "err", err)
	} else {
		log.Info("webhook delivered", "ms", attempt.LastResponseMs)
	}

	attempts.WithLabelValues(attempt.State).Inc()
	if err := w.q.RecordAttempt(ctx, attempt); err != nil {
		log.Error("record attempt", "err", err)
	}

}

// send POSTS a delivery, signed. ANy 2xx is a success, anything else a failure
func (w *Worker) send(ctx context.Context, d webhookdb.ClaimDueRow) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.URL, bytes.NewReader(d.Payload))
	if err != nil {
		return 0, err
	}

	err = signature.Sign(req.Header, d.Secret, d.EventID.String(), time.Now(), d.Payload)
	if err != nil {
		return 0, err
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "payments-webhooks/1")

	resp, err := w.client.Do(req)
	if err != nil {
		return 0, errors.Unwrap(err)
	}

	defer resp.Body.Close()

	io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return resp.StatusCode, fmt.Errorf("receiver answered %s", resp.Status)
	}
	return resp.StatusCode, nil
}

// retry says what happens after a failed attempt: another one, so many seconds from now, or none
func (w *Worker) retry(attempt int) (state string, delaySeconds float64) {
	if attempt > len(w.Schedule) {
		return "failed", 0
	}

	wait := w.Schedule[attempt-1]
	wait += rand.N(wait/10 + 1)
	return "pending", float64(wait.Round(time.Millisecond).Seconds())
}
