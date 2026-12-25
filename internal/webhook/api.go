package webhook

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/chuongtran01/payments/internal/platform/apperr"
	"github.com/chuongtran01/payments/internal/platform/authn"
	"github.com/chuongtran01/payments/internal/platform/httpx"
	"github.com/chuongtran01/payments/internal/transfer/transferevents"
	"github.com/chuongtran01/payments/internal/webhook/signature"
	"github.com/chuongtran01/payments/internal/webhook/webhookdb"
	"github.com/google/uuid"
)

// EventTypes are events an endpoint can subscribe to
var EventTypes = []string{
	transferevents.Completed,
	transferevents.Failed,
	transferevents.ReviewRequired,
}

// The API's JSON shapes. They're separate from the database models on
// purpose: those follow the schema, these are a contract with our clients.
type (
	endpointResponse struct {
		ID         uuid.UUID `json:"id"`
		URL        string    `json:"url"`
		EventTypes []string  `json:"event_types"`
		CreatedAt  time.Time `json:"created_at"`
	}
	// Only when an endpoint is created: its secret is never shown again.
	createdEndpointResponse struct {
		endpointResponse
		Secret string `json:"secret"`
	}
	deliveryResponse struct {
		ID             uuid.UUID `json:"id"`
		EventID        uuid.UUID `json:"event_id"`
		EventType      string    `json:"event_type"`
		State          string    `json:"state"`
		Attempts       int32     `json:"attempts"`
		LastStatus     int32     `json:"last_status"`
		LastError      string    `json:"last_error"`
		LastResponseMs int32     `json:"last_response_ms"`
		NextAttemptAt  time.Time `json:"next_attempt_at"`
		CreatedAt      time.Time `json:"created_at"`
	}
)

var (
	ErrEndpointNotFound = fmt.Errorf("webhook endpoint %w", apperr.ErrNotFound)
	ErrDeliveryNotFound = fmt.Errorf("webhook delivery %w", apperr.ErrNotFound)
)

type API struct {
	q          *webhookdb.Queries
	production bool
	wake       func() // tells the workers there's something to deliver
}

func NewAPI(q *webhookdb.Queries, production bool, wake func()) *API {
	return &API{
		q:          q,
		production: production,
		wake:       wake,
	}
}

func (a *API) Register(mux *http.ServeMux) {
	mux.Handle("POST /v1/webhooks/endpoints", httpx.HandlerFunc(a.create))
	mux.Handle("GET /v1/webhooks/endpoints", httpx.HandlerFunc(a.list))
	mux.Handle("DELETE /v1/webhooks/endpoints/{id}", httpx.HandlerFunc(a.delete))
	mux.Handle("GET /v1/webhooks/deliveries", httpx.HandlerFunc(a.deliveries))
	mux.Handle("POST /v1/webhooks/deliveries/{id}/replay", httpx.HandlerFunc(a.replay))
}

func (a *API) create(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		URL        string   `json:"url"`
		EventTypes []string `json:"event_types"`
	}

	if err := httpx.DecodeJSON(w, r, &req); err != nil {
		return err
	}

	var v apperr.ValidationError
	if err := checkURL(req.URL, a.production); err != nil {
		v.Add("url", err.Error())
	}

	unknown := func(t string) bool {
		return !slices.Contains(EventTypes, t)
	}

	if len(req.EventTypes) == 0 || slices.ContainsFunc(req.EventTypes, unknown) {
		v.Add("event_types", "must list one or more of "+strings.Join(EventTypes, ", "))
	}

	if err := v.Err(); err != nil {
		return err
	}

	user, _ := authn.UserID(r.Context())
	endpoint, err := a.q.CreateEndpoint(r.Context(), webhookdb.CreateEndpointParams{
		ID:         uuid.Must(uuid.NewV7()),
		UserID:     user,
		URL:        req.URL,
		EventTypes: req.EventTypes,
		Secret:     signature.NewSecret(),
	})
	if err != nil {
		return err
	}

	httpx.WriteJSON(w, r, http.StatusCreated, createdEndpointResponse{
		endpointResponse: endpointResponse{
			ID:         endpoint.ID,
			URL:        endpoint.URL,
			EventTypes: endpoint.EventTypes,
			CreatedAt:  endpoint.CreatedAt,
		},
		Secret: endpoint.Secret,
	})
	return nil
}

func (a *API) list(w http.ResponseWriter, r *http.Request) error {
	user, _ := authn.UserID(r.Context())
	endpoints, err := a.q.ListEndpoints(r.Context(), user)
	if err != nil {
		return err
	}

	out := make([]endpointResponse, 0, len(endpoints))
	for _, e := range endpoints {
		out = append(out, endpointResponse{
			ID:         e.ID,
			URL:        e.URL,
			EventTypes: e.EventTypes,
			CreatedAt:  e.CreatedAt,
		})
	}
	httpx.WriteJSON(w, r, http.StatusOK, map[string]any{
		"endpoints": out,
	})
	return nil
}

func (a *API) delete(w http.ResponseWriter, r *http.Request) error {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		return err
	}

	user, _ := authn.UserID(r.Context())
	n, err := a.q.DeleteEndpoint(r.Context(), webhookdb.DeleteEndpointParams{
		ID:     id,
		UserID: user,
	})
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrEndpointNotFound
	}

	w.WriteHeader(http.StatusNoContent)
	return nil
}
