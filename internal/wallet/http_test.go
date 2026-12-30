package wallet_test

import (
	"crypto/ed25519"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/chuongtran01/payments/internal/auth"
	"github.com/chuongtran01/payments/internal/platform/authn"
	"github.com/chuongtran01/payments/internal/platform/idempotency"
	"github.com/chuongtran01/payments/internal/wallet"
	"github.com/google/uuid"
)

// The wallet's HTTP API serves only what the gateway proxies to it: entries,
// statements and conversions. Wallets and deposits are gRPC: see grpc_test.go.

type testAPI struct {
	api    http.Handler
	svc    *wallet.Service
	signer *auth.Signer
}

// newAPI returns the wallet API on the test database, wired up like main does.
func newAPI(t *testing.T) testAPI {
	t.Helper()
	pool := newPool(t)
	svc := wallet.NewService(wallet.NewStore(pool))
	mux := http.NewServeMux()
	wallet.NewHandler(svc, idempotency.NewStore(pool, nil)).Register(mux)
	pub, key, _ := ed25519.GenerateKey(nil)
	return testAPI{
		api:    authn.NewVerifier(pub).Require(mux),
		svc:    svc,
		signer: auth.NewSigner(key, time.Minute),
	}
}

// user returns the API as a new user sees it, and the user's ID.
func (a testAPI) user(t *testing.T) (http.Handler, uuid.UUID) {
	t.Helper()
	id := uuid.New()
	token, err := a.signer.Issue(id, time.Now())
	if err != nil {
		t.Fatalf("issue token: %v", err)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Set("Authorization", "Bearer "+token)
		a.api.ServeHTTP(w, r)
	}), id
}

// wallet opens a wallet for owner, and returns its ID.
func (a testAPI) wallet(t *testing.T, owner uuid.UUID, currency string) uuid.UUID {
	t.Helper()
	w, err := a.svc.CreateWallet(t.Context(), owner.String(), currency)
	if err != nil {
		t.Fatalf("create wallet: %v", err)
	}
	return w.ID
}

// get sends one GET to api, and returns the recorded response.
func get(api http.Handler, path string) *httptest.ResponseRecorder {
	rr := httptest.NewRecorder()
	api.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, path, nil))
	return rr
}

// decode reads a JSON response into a T, the way a client would.
func decode[T any](t *testing.T, rr *httptest.ResponseRecorder) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(rr.Body.Bytes(), &v); err != nil {
		t.Fatalf("decode %s: %v", rr.Body, err)
	}
	return v
}

// The parts of the entries response the tests look at.
type entriesJSON struct {
	Entries []struct {
		Amount wallet.Money `json:"amount"`
	} `json:"entries"`
	NextCursor string `json:"next_cursor"`
}

func TestEntriesPagination(t *testing.T) {
	t.Parallel()
	env := newAPI(t)
	api, owner := env.user(t)
	id := env.wallet(t, owner, "EUR")
	for _, amount := range []int64{100, 200, 300} {
		if _, err := env.svc.Deposit(t.Context(), id, wallet.Money{Amount: amount, Currency: "EUR"}); err != nil {
			t.Fatalf("deposit %d: %v", amount, err)
		}
	}
	// Follow the cursors, two entries per page, and collect every amount.
	var amounts []int64
	pages, cursor := 0, ""
	for pages < 5 {
		rr := get(api, "/v1/wallets/"+id.String()+"/entries?limit=2&cursor="+cursor)
		if rr.Code != http.StatusOK {
			t.Fatalf("status = %d: %s", rr.Code, rr.Body)
		}
		page := decode[entriesJSON](t, rr)
		for _, e := range page.Entries {
			amounts = append(amounts, e.Amount.Amount)
		}
		pages++
		if cursor = page.NextCursor; cursor == "" {
			break
		}
	}
	// Newest first, and every entry exactly once.
	if want := []int64{300, 200, 100}; !slices.Equal(amounts, want) || pages != 2 {
		t.Errorf("got %v in %d pages, want %v in 2", amounts, pages, want)
	}
}
func TestEntriesRejectsBadQueries(t *testing.T) {
	t.Parallel()
	env := newAPI(t)
	api, owner := env.user(t)
	id := env.wallet(t, owner, "USD")
	for _, query := range []string{"limit=0", "limit=101", "limit=ten", "cursor=not-a-cursor"} {
		t.Run(query, func(t *testing.T) {
			rr := get(api, "/v1/wallets/"+id.String()+"/entries?"+query)
			if rr.Code != http.StatusUnprocessableEntity {
				t.Errorf("status = %d, want 422: %s", rr.Code, rr.Body)
			}
		})
	}
}
