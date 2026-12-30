package wallet_test

import (
	"encoding/json"
	"testing"

	"github.com/chuongtran01/payments/internal/platform/events"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// outboxEvents returns the events in the outbox about a wallet, oldest first.
func outboxEvents(t *testing.T, pool *pgxpool.Pool, wallet uuid.UUID) []events.Event {
	t.Helper()
	rows, _ := pool.Query(t.Context(), `
		SELECT payload FROM outbox
		WHERE payload->>'aggregate_id' = $1
		ORDER BY seq`, wallet.String())
	payloads, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	if err != nil {
		t.Fatalf("read outbox: %v", err)
	}
	var evts []events.Event
	for _, p := range payloads {
		var e events.Event
		if err := json.Unmarshal(p, &e); err != nil {
			t.Fatalf("decode event: %v", err)
		}
		evts = append(evts, e)
	}
	return evts
}
