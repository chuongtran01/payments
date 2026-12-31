package transferevents

import (
	"time"

	"github.com/chuongtran01/payments/internal/platform/kafkax"
	"github.com/google/uuid"
)

// Event types: a transfer is over.
const (
	Completed      = "transfer.completed.v1"
	Failed         = "transfer.failed.v1" // refused or reversed: nothing moved
	ReviewRequired = "transfer.review_required.v1"
)

// Topic is the Kafka topic of every transfer event, keyed by transfer: a
// transfer's events stay in order.
const Topic = "transfer.events"

// TopicConfig is the transfer.events topic, like the wallet.events topic.
func TopicConfig(replicas int16) kafkax.Topic {
	return kafkax.Topic{
		Name:       Topic,
		Partitions: 3,
		Replicas:   replicas,
		Retention:  30 * 24 * time.Hour,
	}
}

// Transfer is the data of every transfer event.
type Transfer struct {
	ID            uuid.UUID `json:"id"`
	UserID        uuid.UUID `json:"user_id"`
	FromWalletID  uuid.UUID `json:"from_wallet_id"`
	ToWalletID    uuid.UUID `json:"to_wallet_id"`
	Amount        int64     `json:"amount"`
	Currency      string    `json:"currency"`
	State         string    `json:"state"`
	FailureReason string    `json:"failure_reason,omitempty"`
}
