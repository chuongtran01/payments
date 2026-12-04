package idempotency

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/chuongtran01/payments/internal/platform/httpx"
)

const (
	KeyHeader      = "Idempotency-Key"
	ReplayedHeader = "Idempotency-Replayed"
)

var (
	ErrKeyRequired = httpx.NewError(http.StatusBadRequest, "idempotency_key_required", "requests that move money need an Idempotency-Key header, of 1 to 255 characters")
	ErrKeyReused   = httpx.NewError(http.StatusUnprocessableEntity, "idempotency_key_reused", "this Idempotency-Key has already been used in a different request")
	ErrInProgress  = httpx.NewError(http.StatusConflict, "request_in_progress", "a request with this Idempotency-Key is already in progress, retry later")
)

type Key struct {
	Scope       string
	Value       string
	Fingerprint []byte
}

func NewKey(r *http.Request, scope string, req any) (Key, error) {
	value := r.Header.Get(KeyHeader)
	if value == "" || len(value) > 255 {
		return Key{}, ErrKeyRequired
	}
	fp, err := Fingerprint(r.Method, r.URL.Path, req)
	if err != nil {
		return Key{}, err
	}
	return Key{
		Scope:       scope,
		Value:       value,
		Fingerprint: fp,
	}, nil
}

func Fingerprint(method string, path string, req any) ([]byte, error) {
	b, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("fingerprint: %w", err)
	}
	h := sha256.New()
	fmt.Fprintf(h, "%s %s\n", method, path)
	h.Write(b)
	return h.Sum(nil), nil
}

type Response struct {
	Status   int
	Body     []byte
	Replayed bool
}

func JSON(status int, v any) (Response, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return Response{}, fmt.Errorf("encode response: %w", err)
	}
	return Response{
		Status: status,
		Body:   append(b, '\n'),
	}, nil
}

func (resp Response) Write(w http.ResponseWriter) {
	if resp.Replayed {
		w.Header().Set(ReplayedHeader, "true")
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(resp.Status)
	w.Write(resp.Body)
}
