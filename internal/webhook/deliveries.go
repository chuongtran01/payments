package webhook

import (
	"net/http"

	"github.com/chuongtran01/payments/internal/platform/apperr"
	"github.com/chuongtran01/payments/internal/platform/authn"
	"github.com/chuongtran01/payments/internal/platform/httpx"
	"github.com/chuongtran01/payments/internal/webhook/webhookdb"
	"github.com/google/uuid"
)

func (a *API) deliveries(w http.ResponseWriter, r *http.Request) error {
	endpoint, err := uuid.Parse(r.URL.Query().Get("endpoint"))
	if err != nil {
		var v apperr.ValidationError
		v.Add("endpoint", "must be the ID of one of your endpoints")
		return v.Err()
	}

	user, _ := authn.UserID(r.Context())
	log, err := a.q.ListDeliveries(r.Context(), webhookdb.ListDeliveriesParams{
		UserID:     user,
		EndpointID: endpoint,
	})
	if err != nil {
		return err
	}

	out := make([]deliveryResponse, 0, len(log))
	for _, d := range log {
		out = append(out, deliveryResponse{
			ID:             d.ID,
			EventID:        d.EventID,
			EventType:      d.EventType,
			State:          d.State,
			Attempts:       d.Attempts,
			LastStatus:     d.LastStatus,
			LastError:      d.LastError,
			LastResponseMs: d.LastResponseMs,
			NextAttemptAt:  d.NextAttemptAt,
			CreatedAt:      d.CreatedAt,
		})
	}
	httpx.WriteJSON(w, r, http.StatusOK, map[string]any{
		"deliveries": out,
	})
	return nil
}

func (a *API) replay(w http.ResponseWriter, r *http.Request) error {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		return ErrDeliveryNotFound
	}

	user, _ := authn.UserID(r.Context())
	n, err := a.q.Replay(r.Context(), webhookdb.ReplayParams{
		ID:     id,
		UserID: user,
	})
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrDeliveryNotFound
	}

	a.wake()
	httpx.WriteJSON(w, r, http.StatusAccepted, map[string]string{
		"id":    id.String(),
		"state": "pending",
	})
	return nil
}
