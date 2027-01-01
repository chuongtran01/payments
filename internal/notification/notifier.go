package notification

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/chuongtran01/payments/internal/platform/events"
	"github.com/google/uuid"
)

type Notifier struct {
	store  *Store
	users  Users
	sender Sender
	logger *slog.Logger
	// MaxAttempts is how many times Consume tries an event in place, Backoff
	// apart and growing, before it goes to the retry topic.
	MaxAttempts int
	Backoff     time.Duration
	// RetryTopic is where an event goes to be tried again later, RetryDelay
	// after each failure there, RetryAttempts more times before it's a dead
	// letter.
	RetryTopic    string
	RetryDelay    time.Duration
	RetryAttempts int
}

func NewNotifier(store *Store, users Users, sender Sender, logger *slog.Logger) *Notifier {
	return &Notifier{
		store:         store,
		users:         users,
		sender:        sender,
		logger:        logger,
		MaxAttempts:   3,
		Backoff:       time.Second,
		RetryTopic:    RetryTopic,
		RetryDelay:    30 * time.Second,
		RetryAttempts: 4,
	}
}

func (n *Notifier) Notify(ctx context.Context, evt events.Event) error {
	m, ok, err := compose(evt)
	if err != nil || !ok {
		return err
	}
	if m.To, err = n.users.Email(ctx, m.UserID); err != nil {
		return err
	}
	sent, err := n.store.Deliver(ctx, m, func() error { return n.sender.Send(ctx, m) })
	if err != nil {
		return err
	}
	if !sent {
		n.logger.InfoContext(ctx, "already sent, skipping", "type", evt.Type)
		return nil
	}
	n.logger.InfoContext(ctx, "notification sent", "type", evt.Type, "to", m.To)
	return nil
}

func (n *Notifier) process(ctx context.Context, data []byte) error {
	var evt events.Event
	if err := json.Unmarshal(data, &evt); err != nil {
		return Permanent(fmt.Errorf("decode event: %w", err))
	}
	if evt.ID == uuid.Nil {
		return Permanent(fmt.Errorf("event %q has no ID", evt.Type))
	}
	return n.Notify(ctx, evt)
}
