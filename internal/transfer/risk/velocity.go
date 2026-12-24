package risk

import (
	"context"
	_ "embed"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

//go:embed velocity.lua
var velocityLua string

var velocityScript = redis.NewScript(velocityLua)

// Recent is user's recent transfer.
type Recent struct {
	Count  int   // in the count window
	Amount int64 // in the amount window, in US cents
}

type Velocity struct {
	rbd                       *redis.Client
	countWindow, amountWindow time.Duration
}

func NewVelocity(rbd *redis.Client, countWindow, amountWindow time.Duration) *Velocity {
	return &Velocity{
		rbd:          rbd,
		countWindow:  countWindow,
		amountWindow: amountWindow,
	}
}

func (v *Velocity) Record(ctx context.Context, user, id uuid.UUID, amount int64) (Recent, error) {
	key := "risk:velocity:" + user.String()
	member := fmt.Sprintf("%s:%d", id, amount)
	res, err := velocityScript.Run(ctx, v.rbd, []string{key}, member, v.countWindow.Milliseconds(), v.amountWindow.Milliseconds()).Int64Slice()
	if err != nil {
		return Recent{}, fmt.Errorf("velocity of %s: %w", user, err)
	}
	return Recent{
		Count:  int(res[0]),
		Amount: res[1],
	}, nil
}
