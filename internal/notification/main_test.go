package notification_test

import (
	"testing"

	"github.com/chuongtran01/payments/internal/platform/testkit"
)

var (
	postgresURL string
	brokers     []string
)

func TestMain(m *testing.M) {
	testkit.Main(m, func(k *testkit.Kit) {
		postgresURL = k.Postgres("notification")
		brokers = k.Kafka()
	})
}
