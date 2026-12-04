package auth

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"runtime"
	"strings"

	"golang.org/x/crypto/argon2"
)

type Params struct {
	Memory  uint32
	Time    uint32
	Threads uint8
}

var DefaultParams = Params{
	Memory:  64 * 1024,
	Time:    3,
	Threads: 4,
}

const (
	saltLength = 16 // bytes
	keyLength  = 32 // bytes
)

var errMalformedHash = errors.New("malformed password hash")

var hashSlots = make(chan struct{}, runtime.GOMAXPROCS(0))

var b64 = base64.RawStdEncoding

func HashPassword(ctx context.Context, password string) (string, error) {
	salt := make([]byte, saltLength)
	rand.Read(salt)

	p := DefaultParams
	key, err := derive(ctx, password, salt, p, keyLength)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("$argon2id$v=%d$m=%d,t=%d,p=%d$%s$%s", argon2.Version, p.Memory, p.Time, p.Threads, b64.EncodeToString(salt), b64.EncodeToString(key)), nil
}

func VerifyPassword(ctx context.Context, password, encodedHash string) (bool, error) {
	p, salt, key, err := decodeHash(encodedHash)
	if err != nil {
		return false, err
	}

	other, err := derive(ctx, password, salt, p, uint32(len(key)))
	if err != nil {
		return false, err
	}
	return subtle.ConstantTimeCompare(key, other) == 1, nil
}

func derive(ctx context.Context, password string, salt []byte, p Params, n uint32) ([]byte, error) {
	select {
	case hashSlots <- struct{}{}:
		defer func() {
			<-hashSlots
		}()
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	return argon2.IDKey([]byte(password), salt, p.Time, p.Memory, p.Threads, n), nil
}

func decodeHash(encodedHash string) (p Params, salt, key []byte, err error) {
	parts := strings.Split(encodedHash, "$") // "", "argon2id", "v=19.", params, salt, hash
	if len(parts) != 6 || parts[1] != "argon2id" || parts[2] != fmt.Sprintf("v=%d", argon2.Version) {
		return p, nil, nil, errMalformedHash
	}

	if _, err := fmt.Sscanf(parts[3], "m=%d,t=%d,p=%d", &p.Memory, &p.Time, &p.Threads); err != nil {
		return p, nil, nil, errMalformedHash
	}

	salt, err = b64.DecodeString(parts[4])
	if err != nil {
		return p, nil, nil, errMalformedHash
	}

	key, err = b64.DecodeString(parts[5])
	if err != nil {
		return p, nil, nil, errMalformedHash
	}

	if p.Time == 0 || p.Threads == 0 || len(salt) == 0 || len(key) == 0 {
		return p, nil, nil, errMalformedHash
	}
	return p, salt, key, nil
}
