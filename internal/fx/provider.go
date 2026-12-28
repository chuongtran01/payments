package fx

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
)

var ErrNoRate = errors.New("fx: no rate")

type Provider interface {
	Rate(ctx context.Context, from, to string) (Rate, error)
}

type Static map[string]Rate

func (s Static) Rate(_ context.Context, from, to string) (Rate, error) {
	r, ok := s[from+"/"+to]
	if !ok {
		return 0, ErrNoRate
	}
	return r, nil
}

//go:embed devrates.json
var devRates []byte

func DevRates(env string) (Static, error) {
	if env == "production" {
		return nil, errors.New("fx: the development rates can't price real money: configure a provider")
	}
	var s Static
	if err := json.Unmarshal(devRates, &s); err != nil {
		return nil, fmt.Errorf("devrates.json: %w", err)
	}
	return s, nil
}
