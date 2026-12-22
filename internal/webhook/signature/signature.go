package signature

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	HeaderID        = "Webhook-Id"
	HeaderTimestamp = "Webhook-Timestamp"
	HeaderSignature = "Webhook-Signature"
)

// How far a message's timestamp may be from receivers' clock
const Tolerance = 5 * time.Minute

var (
	ErrMissingHeaders = errors.New("signature: missing webhook headers")
	ErrTimestamp      = errors.New("signature: timestamp outside the tolerance")
	ErrNoMatch        = errors.New("signature: no signature matches")
)

const secretPrefix = "whsec_"

func NewSecret() string {
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	return secretPrefix + base64.StdEncoding.EncodeToString(key)
}

// mac returns v1, then base64 HMAC-SHA256 of id.timestamp.body
func mac(secret, id string, ts int64, body []byte) (string, error) {
	key, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(secret, secretPrefix))
	if err != nil {
		return "", fmt.Errorf("signature: invalid secret: %w", err)
	}

	h := hmac.New(sha256.New, key)
	fmt.Fprintf(h, "%s.%d.", id, ts)
	h.Write(body)
	return "v1," + base64.StdEncoding.EncodeToString(h.Sum(nil)), nil
}

func Sign(h http.Header, secret, id string, at time.Time, body []byte) error {
	sig, err := mac(secret, id, at.Unix(), body)
	if err != nil {
		return err
	}

	h.Set(HeaderID, id)
	h.Set(HeaderTimestamp, strconv.FormatInt(at.Unix(), 10))
	h.Set(HeaderSignature, sig)

	return nil
}

func Verify(h http.Header, secret string, body []byte, now time.Time) error {
	id, tsStr, sigs := h.Get(HeaderID), h.Get(HeaderTimestamp), h.Get(HeaderSignature)
	if id == "" || tsStr == "" || sigs == "" {
		return ErrMissingHeaders
	}

	sec, err := strconv.ParseInt(tsStr, 10, 64)
	if err != nil {
		return ErrTimestamp
	}
	if d := now.Sub(time.Unix(sec, 0)); d > Tolerance || d < -Tolerance {
		return ErrTimestamp
	}

	want, err := mac(secret, id, sec, body)
	if err != nil {
		return err
	}

	// Several signatures can be provided, separated by whitespace while a secret is rotated
	for sig := range strings.FieldsSeq(sigs) {
		if hmac.Equal([]byte(sig), []byte(want)) {
			return nil
		}
	}

	return ErrNoMatch
}
