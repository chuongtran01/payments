package notification

import (
	"context"
	"fmt"

	"github.com/chuongtran01/payments/internal/notification/notificationdb"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct {
	pool *pgxpool.Pool
	q    *notificationdb.Queries
}

func NewStore(db *pgxpool.Pool) *Store {
	return &Store{
		pool: db,
		q:    notificationdb.New(db),
	}
}

func (s *Store) Deliver(ctx context.Context, m Message, send func() error) (bool, error) {
	sent := false
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		n, err := s.q.WithTx(tx).InsertNotification(ctx, notificationdb.InsertNotificationParams{
			EventID:   m.EventID,
			UserID:    m.UserID,
			Recipient: m.To,
			Subject:   m.Subject,
		})
		if err != nil || n == 0 {
			return err
		}
		sent = true
		return send()
	})
	if err != nil {
		return false, fmt.Errorf("deliver: %w", err)
	}
	return sent, nil
}

type DeadLetter = notificationdb.DeadLetter

func (s *Store) DeadLetter(ctx context.Context, d notificationdb.InsertDeadLetterParams) error {
	if err := s.q.InsertDeadLetter(ctx, d); err != nil {
		return fmt.Errorf("dead letter %s/%d/%d: %w", d.Topic, d.Partition, d.Offset, err)
	}
	return nil
}

func (s *Store) DeadLetters(ctx context.Context) ([]DeadLetter, error) {
	return s.q.ListDeadLetters(ctx)
}

func (s *Store) Replayed(ctx context.Context, d DeadLetter) error {
	return s.q.MarkReplayed(ctx, notificationdb.MarkReplayedParams{Topic: d.Topic, Partition: d.Partition, Offset: d.Offset})
}
