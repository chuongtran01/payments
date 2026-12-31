package kafkax_test

import (
	"testing"

	"github.com/chuongtran01/payments/internal/platform/testkit"
)

var brokers []string

func TestMain(m *testing.M) {
	testkit.Main(m, func(k *testkit.Kit) {
		brokers = k.Kafka()
	})
}
