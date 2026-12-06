package auth

import (
	"context"
	"crypto/ed25519"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/chuongtran01/payments/internal/auth/authdb"
	"github.com/chuongtran01/payments/internal/platform/postgres"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// These tests are inside the package, unlike the others, because they play
// the part of a refresh that is still running, and need the database for it.

const racePassword = "correct horse battery"

func newRaceService(t *testing.T) (*Service, *pgxpool.Pool) {
	t.Helper()
	dsn := os.Getenv("AUTH_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("AUTH_TEST_DATABASE_URL not set, skipping integration test")
	}
	pool, err := postgres.NewPool(t.Context(), dsn, 8)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pool.Close)
	_, key, _ := ed25519.GenerateKey(nil)
	return NewService(pool, NewSigner(key, 15*time.Minute), 24*time.Hour), pool
}

// newChain registers a user, logs in, and refreshes once. It returns the first
// refresh token, which is now rotated, the current one, and their family.
func newChain(t *testing.T, svc *Service) (stale, current Tokens, family uuid.UUID) {
	t.Helper()
	ctx := t.Context()
	email := uuid.NewString() + "@example.com"
	if _, err := svc.Register(ctx, email, racePassword); err != nil {
		t.Fatalf("register: %v", err)
	}
	stale, err := svc.Login(ctx, email, racePassword)
	if err != nil {
		t.Fatalf("login: %v", err)
	}
	current, err = svc.Refresh(ctx, stale.Refresh)
	if err != nil {
		t.Fatalf("refresh: %v", err)
	}
	family, err = svc.q.GetRefreshTokenFamily(ctx, hashToken(current.Refresh))
	if err != nil {
		t.Fatalf("family: %v", err)
	}
	return stale, current, family
}

// survivors counts the tokens of a family that are still unrevoked.
func survivors(t *testing.T, pool *pgxpool.Pool, family uuid.UUID) int {
	t.Helper()
	var n int
	err := pool.QueryRow(t.Context(),
		`SELECT count(*) FROM refresh_tokens WHERE family_id = $1 AND revoked_at IS NULL`, family).Scan(&n)
	if err != nil {
		t.Fatalf("count survivors: %v", err)
	}
	return n
}

// A refresh that is still running has made a token that no one else can see
// yet. A revoke that doesn't wait for it would miss that token, and leave it
// working. So the revoke has to wait, and then revoke it too.
func TestRevokeWaitsForRefreshInProgress(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		revoke func(ctx context.Context, svc *Service, stale, current Tokens) error
		err    error
	}{
		{"reuse of a rotated token", func(ctx context.Context, svc *Service, stale, _ Tokens) error {
			_, err := svc.Refresh(ctx, stale.Refresh)
			return err
		}, ErrInvalidRefreshToken},
		{"logout", func(ctx context.Context, svc *Service, _, current Tokens) error {
			return svc.Logout(ctx, current.Refresh)
		}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			svc, pool := newRaceService(t)
			stale, current, family := newChain(t, svc)

			// A refresh in progress: it holds the family's lock, and has made a
			// new token that isn't committed yet.
			tx, err := pool.Begin(t.Context())
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			defer tx.Rollback(t.Context())
			if err := authdb.New(tx).LockFamily(t.Context(), family); err != nil {
				t.Fatalf("lock family: %v", err)
			}
			_, err = tx.Exec(t.Context(), `
				INSERT INTO refresh_tokens (user_id, token_hash, family_id, expires_at)
				SELECT user_id, $1, family_id, now() + interval '1 day'
				FROM refresh_tokens WHERE token_hash = $2`,
				hashToken(uuid.NewString()), hashToken(current.Refresh))
			if err != nil {
				t.Fatalf("insert in-flight token: %v", err)
			}

			done := make(chan error, 1)
			go func() { done <- tt.revoke(t.Context(), svc, stale, current) }()

			select {
			case err := <-done:
				t.Fatalf("revoked (%v) while a refresh was still in progress: it can miss that refresh's new token", err)
			case <-time.After(300 * time.Millisecond): // still waiting, as it should
			}

			if err := tx.Commit(t.Context()); err != nil {
				t.Fatalf("commit: %v", err)
			}
			select {
			case err := <-done:
				if !errors.Is(err, tt.err) {
					t.Errorf("err = %v, want %v", err, tt.err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the revoke never finished after the refresh did")
			}
			if n := survivors(t, pool, family); n != 0 {
				t.Errorf("%d token(s) of the family survived the revoke", n)
			}
		})
	}
}

// The same race with no staging: refreshes and reuse detection racing for
// real. However they interleave, the family must end up fully revoked. This
// one finds the bug only when the timing is unlucky, so the test above is the
// one that can be relied on.
func TestRefreshRacingReuseRevokesFamily(t *testing.T) {
	t.Parallel()
	svc, pool := newRaceService(t)
	for range 15 {
		stale, current, family := newChain(t, svc)
		var wg sync.WaitGroup
		wg.Go(func() { svc.Refresh(t.Context(), current.Refresh) }) // the real client
		wg.Go(func() { svc.Refresh(t.Context(), stale.Refresh) })   // the thief
		wg.Wait()
		if n := survivors(t, pool, family); n != 0 {
			t.Fatalf("%d token(s) survived: a refresh slipped past the revoke", n)
		}
	}
}
