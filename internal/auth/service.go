package auth

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"net/mail"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/chuongtran01/payments/internal/auth/authdb"
	"github.com/chuongtran01/payments/internal/platform/apperr"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrEmailTaken          = fmt.Errorf("%w: email already registered", apperr.ErrConflict)
	ErrInvalidCredentials  = fmt.Errorf("%w: invalid email or password", apperr.ErrUnauthenticated)
	ErrInvalidRefreshToken = fmt.Errorf("%w: invalid refresh token", apperr.ErrUnauthenticated)
	ErrUserNotFound        = fmt.Errorf("%w: user not found", apperr.ErrNotFound)
)

type User struct {
	ID        uuid.UUID
	Email     string
	CreatedAt time.Time
}

func toUser(u authdb.User) User {
	return User{
		ID:        u.ID,
		Email:     u.Email,
		CreatedAt: u.CreatedAt,
	}
}

type Tokens struct {
	Access    string
	ExpiresIn time.Duration
	Refresh   string
}

type Service struct {
	pool       *pgxpool.Pool
	q          *authdb.Queries
	signer     *Signer
	refreshTTL time.Duration
	dummyHash  string
}

func NewService(pool *pgxpool.Pool, signer *Signer, refreshTTL time.Duration) *Service {
	dummy, _ := HashPassword(context.Background(), rand.Text())
	return &Service{
		pool:       pool,
		q:          authdb.New(pool),
		signer:     signer,
		refreshTTL: refreshTTL,
		dummyHash:  dummy,
	}
}

func (s *Service) Register(ctx context.Context, email, password string) (User, error) {
	email = strings.TrimSpace(email)
	var v apperr.ValidationError
	if addr, err := mail.ParseAddress(email); err != nil || addr.Address != email || len(email) > 254 {
		v.Add("email", "must be a valid email")
	}
	if n := utf8.RuneCountInString(password); n < 12 || n > 128 {
		v.Add("password", "must be between 12 and 128 characters")
	}
	if err := v.Err(); err != nil {
		return User{}, err
	}

	hash, err := HashPassword(ctx, password)
	if err != nil {
		return User{}, err
	}

	u, err := s.q.CreateUser(ctx, authdb.CreateUserParams{
		Email:        email,
		PasswordHash: hash,
	})
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == "23505" {
		return User{}, ErrEmailTaken // unique_violation
	}
	if err != nil {
		return User{}, fmt.Errorf("create user: %w", err)
	}
	return toUser(u), nil
}

func (s *Service) Login(ctx context.Context, email, password string) (Tokens, error) {
	u, err := s.q.GetUserByEmail(ctx, strings.TrimSpace(email))
	if errors.Is(err, pgx.ErrNoRows) {
		VerifyPassword(ctx, password, s.dummyHash)
		return Tokens{}, ErrInvalidCredentials
	}
	if err != nil {
		return Tokens{}, fmt.Errorf("get user: %w", err)
	}

	ok, err := VerifyPassword(ctx, password, u.PasswordHash)
	if err != nil {
		return Tokens{}, err
	}
	if !ok {
		return Tokens{}, ErrInvalidCredentials
	}

	return s.issue(ctx, s.q, u.ID, uuid.New(), nil)
}

// issue makes a new pair of tokens for a user: an access token, and a refresh
// token in family. parent is the refresh token it replaces, or nil.
func (s *Service) issue(
	ctx context.Context, q *authdb.Queries, userID, family uuid.UUID, parent *uuid.UUID,
) (Tokens, error) {
	u, err := q.GetUser(ctx, userID)
	if err != nil {
		return Tokens{}, fmt.Errorf("get user: %w", err)
	}

	now := time.Now()
	access, err := s.signer.Issue(userID, now, u.Roles...)
	if err != nil {
		return Tokens{}, err
	}
	refresh := newRefreshToken()
	err = q.CreateRefreshToken(ctx, authdb.CreateRefreshTokenParams{
		UserID:    userID,
		TokenHash: hashToken(refresh),
		FamilyID:  family,
		ParentID:  parent,
		ExpiresAt: now.Add(s.refreshTTL),
	})
	if err != nil {
		return Tokens{}, fmt.Errorf("store refresh token: %w", err)
	}
	return Tokens{Access: access, ExpiresIn: s.signer.ttl, Refresh: refresh}, nil
}

func (s *Service) Refresh(ctx context.Context, token string) (Tokens, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Tokens{}, fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx)

	q := s.q.WithTx(tx)

	// Take the family's lock before reading the token. A revoke of the family
	// takes it too, so a revoke can't run while a refresh is still making its
	// new token, and miss it.
	family, err := q.GetRefreshTokenFamily(ctx, hashToken(token))
	if errors.Is(err, pgx.ErrNoRows) {
		return Tokens{}, ErrInvalidRefreshToken
	}
	if err != nil {
		return Tokens{}, fmt.Errorf("get refresh token family: %w", err)
	}
	if err := q.LockFamily(ctx, family); err != nil {
		return Tokens{}, fmt.Errorf("lock family: %w", err)
	}

	old, err := q.GetRefreshTokenForUpdate(ctx, hashToken(token))
	if errors.Is(err, pgx.ErrNoRows) {
		return Tokens{}, ErrInvalidRefreshToken
	}
	if err != nil {
		return Tokens{}, fmt.Errorf("get refresh token: %w", err)
	}

	switch {
	case old.RevokedAt.Valid || !old.ExpiresAt.After(time.Now()):
		return Tokens{}, ErrInvalidRefreshToken
	case old.RotatedAt.Valid:
		n, err := q.RevokeFamily(ctx, old.FamilyID)
		if err != nil {
			return Tokens{}, fmt.Errorf("revoke family: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return Tokens{}, fmt.Errorf("commit: %w", err)
		}
		slog.WarnContext(ctx, "refresh token reused, family revoked", "user_id", old.UserID, "family_id", old.FamilyID, "revoked", n)
		return Tokens{}, ErrInvalidRefreshToken
	}

	if err := q.RotateRefreshToken(ctx, old.ID); err != nil {
		return Tokens{}, fmt.Errorf("rotate refresh token: %w", err)
	}
	tokens, err := s.issue(ctx, q, old.UserID, old.FamilyID, &old.ID)
	if err != nil {
		return Tokens{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Tokens{}, fmt.Errorf("commit: %w", err)
	}
	return tokens, nil
}

func (s *Service) Logout(ctx context.Context, token string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx)

	q := s.q.WithTx(tx)

	family, err := q.GetRefreshTokenFamily(ctx, hashToken(token))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil // nothing to revoke, and no reason to tell the caller
	}
	if err != nil {
		return fmt.Errorf("get refresh token family: %w", err)
	}
	// Wait for a refresh in progress, so its new token is revoked too.
	if err := q.LockFamily(ctx, family); err != nil {
		return fmt.Errorf("lock family: %w", err)
	}
	if _, err := q.RevokeFamily(ctx, family); err != nil {
		return fmt.Errorf("revoke family: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}

func (s *Service) User(ctx context.Context, id uuid.UUID) (User, error) {
	u, err := s.q.GetUser(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return User{}, ErrUserNotFound
	}
	if err != nil {
		return User{}, fmt.Errorf("get user: %w", err)
	}
	return toUser(u), nil
}
