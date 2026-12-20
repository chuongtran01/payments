package testkit

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/testcontainers/testcontainers-go"
	tclog "github.com/testcontainers/testcontainers-go/log"
	"github.com/testcontainers/testcontainers-go/modules/nats"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/modules/redis"
)

const (
	postgresImage = "postgres:17-alpine"
	natsImage     = "nats:2.11-alpine"
	redisImage    = "redis:8-alpine"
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

	dir := filepath.Join(moduleRoot(), "db", service, "migrations")
	migrations, _ := filepath.Glob(filepath.Join(dir, "*.up.sql")) // sorted: oldest first
	if len(migrations) == 0 {
		k.err = fmt.Errorf("no migrations in %s", service)
		return ""
	}

	c, err := postgres.Run(
		k.ctx,
		postgresImage,
		postgres.WithDatabase(service),
		postgres.WithUsername("payments"),
		postgres.WithPassword("payments"),
		postgres.WithOrderedInitScripts(migrations...),
		postgres.BasicWaitStrategies(),
	)
	if !k.keep(c, err) {
		return ""
	}
	url, err := c.ConnectionString(k.ctx, "sslmode=disable")
	k.err = err
	return url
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
