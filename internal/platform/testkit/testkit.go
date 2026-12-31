package testkit

import (
	"context"
	"flag"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/chuongtran01/payments/db"
	pg "github.com/chuongtran01/payments/internal/platform/postgres"
	"github.com/testcontainers/testcontainers-go"
	tclog "github.com/testcontainers/testcontainers-go/log"
	"github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/testcontainers/testcontainers-go/modules/nats"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/modules/redis"
)

const (
	postgresImage = "postgres:17-alpine"
	natsImage     = "nats:2.11-alpine"
	redisImage    = "redis:8-alpine"
	// testcontainers' Kafka module runs Confluent's image, not apache/kafka:
	// Confluent Platform 8.2 is Kafka 4.2, as in Compose.
	kafkaImage = "confluentinc/confluent-local:8.2.0"
)

type Kit struct {
	ctx        context.Context
	containers []testcontainers.Container
	err        error
}

func Main(m *testing.M, start func(*Kit)) {
	flag.Parse()
	if testing.Short() {
		os.Exit(m.Run())
	}
	if !testing.Verbose() {
		tclog.SetDefault(tclog.NewNoopLogger()) // only -v shows the containers
	}

	k := &Kit{ctx: context.Background()}
	start(k)

	code := 1
	if k.err != nil {
		fmt.Fprintln(os.Stderr, "testkit:", k.err)
	} else {
		code = m.Run()
	}

	for _, c := range k.containers {
		testcontainers.TerminateContainer(c)
	}

	os.Exit(code)
}

func (k *Kit) keep(c testcontainers.Container, err error) bool {
	k.containers = append(k.containers, c)
	k.err = err
	return err == nil
}

func (k *Kit) Postgres(service string) string {
	if k.err != nil {
		return ""
	}

	scripts, _ := filepath.Glob(filepath.Join(moduleRoot(), "deploy", "postgres", "*.sql")) //sorted
	c, err := postgres.Run(
		k.ctx,
		postgresImage,
		// Not the service's: deploy/postgres creates that one, with its owner,
		// as in Compose.
		postgres.WithDatabase("payments"),
		postgres.WithUsername("payments"),
		postgres.WithPassword("payments"),
		postgres.WithOrderedInitScripts(scripts...),
		postgres.BasicWaitStrategies(),
	)
	if !k.keep(c, err) {
		return ""
	}
	dsn, err := c.ConnectionString(k.ctx, "sslmode=disable")
	if err != nil {
		k.err = err
		return ""
	}

	u, _ := url.Parse(dsn)
	u.Path = "/" + service
	owner := *u
	owner.User = url.UserPassword(service+"_owner", service+"_owner")
	_, k.err = pg.Migrate(owner.String(), db.Migrations(service))
	return u.String()
}

func (k *Kit) NATS() string {
	if k.err != nil {
		return ""
	}

	c, err := nats.Run(k.ctx, natsImage)
	if !k.keep(c, err) {
		return ""
	}

	url, err := c.ConnectionString(k.ctx)
	k.err = err
	return url
}

// Kafka starts a broker, and returns its addresses.
func (k *Kit) Kafka() []string {
	if k.err != nil {
		return nil
	}

	c, err := kafka.Run(k.ctx, kafkaImage)
	if !k.keep(c, err) {
		return nil
	}

	brokers, err := c.Brokers(k.ctx)
	k.err = err
	return brokers
}

func (k *Kit) Redis() string {
	if k.err != nil {
		return ""
	}

	c, err := redis.Run(k.ctx, redisImage)
	if !k.keep(c, err) {
		return ""
	}

	url, err := c.ConnectionString(k.ctx)
	k.err = err
	return url
}

func moduleRoot() string {
	dir, _ := os.Getwd()
	for dir != filepath.Dir(dir) {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		dir = filepath.Dir(dir)
	}
	return dir
}
