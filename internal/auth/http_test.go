package auth_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/chuongtran01/payments/internal/auth"
	"github.com/google/uuid"
)

func TestInternalUser(t *testing.T) {
	t.Parallel()
	svc, verifier := newService(t)
	mux := http.NewServeMux()
	auth.NewHandler(svc, verifier).RegisterInternal(mux)
	u, err := svc.Register(t.Context(), uuid.NewString()+"@example.com", password)
	if err != nil {
		t.Fatalf("register: %v", err)
	}

	tests := []struct {
		name   string
		id     string
		status int
	}{
		{"a user", u.ID.String(), http.StatusOK},
		{"no such user", uuid.NewString(), http.StatusNotFound},
		{"not an ID", "42", http.StatusNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rr := httptest.NewRecorder()
			mux.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/internal/users/"+tt.id, nil))
			if rr.Code != tt.status {
				t.Fatalf("status = %d, want %d: %s", rr.Code, tt.status, rr.Body)
			}
			if tt.status != http.StatusOK {
				return
			}
			var got struct {
				ID    uuid.UUID `json:"id"`
				Email string    `json:"email"`
			}
			if err := json.NewDecoder(rr.Body).Decode(&got); err != nil {
				t.Fatalf("decode: %v", err)
			}
			if got.ID != u.ID || got.Email != u.Email {
				t.Errorf("user = %+v, want %s %s", got, u.ID, u.Email)
			}
		})
	}
}
