-- name: CreateRefreshToken :exec
INSERT INTO refresh_tokens (user_id, token_hash, family_id, parent_id, expires_at)
VALUES ($1, $2, $3, $4, $5);

-- name: GetRefreshTokenForUpdate :one
-- Locks the token's row: two refreshes with the same token take turns.
-- Returns it even if it was rotated or revoked: the caller needs the row to
-- detect reuse, and has to check rotated_at, revoked_at and expires_at itself.
SELECT * FROM refresh_tokens
WHERE token_hash = $1
FOR UPDATE;

-- name: RotateRefreshToken :exec
UPDATE refresh_tokens
SET rotated_at = now()
WHERE id = $1;

-- name: RevokeFamily :execrows
UPDATE refresh_tokens
SET revoked_at = now()
WHERE family_id = $1 AND revoked_at IS NULL;

-- name: GetRefreshTokenFamily :one
-- Finds the family of the token with this hash, without locking anything.
SELECT family_id FROM refresh_tokens WHERE token_hash = $1;

-- name: LockFamily :exec
-- Waits for any other transaction holding this family's lock, then holds it
-- until this one ends. Refreshing and revoking a family both take it first, so
-- a revoke can't miss a token that a refresh is still creating.
SELECT pg_advisory_xact_lock(hashtextextended(sqlc.arg(family_id)::uuid::text, 0));
