package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/chuongtran01/payments/db"
	"github.com/chuongtran01/payments/internal/notification"
	"github.com/chuongtran01/payments/internal/platform/config"
	"github.com/chuongtran01/payments/internal/platform/health"
	"github.com/chuongtran01/payments/internal/platform/httpx"
	"github.com/chuongtran01/payments/internal/platform/kafkax"
	"github.com/chuongtran01/payments/internal/platform/logging"
	"github.com/chuongtran01/payments/internal/platform/mtls"
	"github.com/chuongtran01/payments/internal/platform/postgres"
	"github.com/chuongtran01/payments/internal/platform/telemetry"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// version is stamped at build time: go build -ldflags "-X main.version=v1.2.3".
var version = "dev"

func main() {
	replay := flag.Bool("replay-dead-letters", false, "send the dead letters again, and exit")
	healthcheck := flag.Bool("healthcheck", false, "exit 0 if the service is ready: for Docker")
	migrate := flag.Bool("migrate", false, "apply the database migrations, and exit")
	flag.Parse()

	cfg, err := loadConfig(config.New(os.LookupEnv))
	if err != nil {
		// There's no logger yet: its settings are part of the configuration.
		fmt.Fprintln(os.Stderr, "notification:", err)
		os.Exit(2)
	}

	// Docker's health check: the binary checks itself, then exit
	if *healthcheck {
		if err := health.Probe(cfg.HTTPAddr); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}

	logger := logging.New(os.Stdout, logging.Options{
		Service: "notification",
		Version: version,
		Level:   cfg.LogLevel,
		Format:  cfg.LogFormat,
	})
	// Code that logs through the slog package functions gets our logger too.
	slog.SetDefault(logger)
	logger.Info("starting", "env", cfg.Env, "log_level", cfg.LogLevel.String())

	// Apply migrations then exit. One-shot step before a new version starts, in Compose, and in Kubernetes
	if *migrate {
		version, err := postgres.Migrate(cfg.DatabaseURL, db.Migrations("notification"))
		if err != nil {
			logger.Error("migrate", "err", err)
			os.Exit(1)
		}
		logger.Info("database migrated", "schema_version", version)
		return
	}

	// Traces go to the collector in OTEL_EXPORTER_OTLP_ENDPOINT, if there is one.
	stopTracing, err := telemetry.Setup(
		context.Background(),
		telemetry.Options{Service: "notification", Version: version, Env: cfg.Env},
	)
	if err != nil {
		logger.Error("telemetry", "err", err)
		os.Exit(1)
	}

	pool, err := postgres.NewPool(context.Background(), cfg.DatabaseURL, int32(cfg.DBMaxConns))
	if err != nil {
		logger.Error("connect to postgres", "err", err)
		os.Exit(1)
	}
	logger.Info("connected to postgres", "max_conns", pool.Config().MaxConns)

	certs, err := mtls.Load(cfg.TLSDir)
	if err != nil {
		logger.Error("load certificiates", "err", err)
		os.Exit(1)
	}
	toAuth := &http.Transport{
		TLSClientConfig: certs.Client("auth"),
	}

	notifier := notification.NewNotifier(
		notification.NewStore(pool),
		notification.NewCachedUsers(
			notification.AuthUsers{
				BaseURL: cfg.AuthURL,
				Client: &http.Client{
					Timeout:   5 * time.Second,
					Transport: otelhttp.NewTransport(toAuth), // a span, and the context
				},
			},
			time.Minute,
		),
		&notification.SMTP{Addr: cfg.SMTPAddr, From: "no-reply@payments.example"},
		logger,
	)
	if *replay {
		n, err := notifier.Replay(context.Background())
		pool.Close()
		if err != nil {
			logger.Error("replay dead letters", "err", err)
			os.Exit(1)
		}
		logger.Info("dead letters replayed", "sent", n)
		return
	}

	// One group on both event topics, made by the services that publish to
	// them. The retry topic is ours: we make it.
	kafka, err := kafkax.NewClient(cfg.KafkaBrokers, "notification", logger,
		notification.ConsumerOpts(notification.Group, notification.Topics...)...)
	if err != nil {
		logger.Error("kafka client", "err", err)
		os.Exit(1)
	}
	if err := kafkax.EnsureTopic(context.Background(), kafka, notification.RetryTopicConfig(int16(cfg.KafkaReplicas))); err != nil {
		logger.Error("kafka topic", "err", err)
		os.Exit(1)
	}
	// The retry topic's group needs a client of its own.
	retryKafka, err := kafkax.NewClient(cfg.KafkaBrokers, "notification-retry", logger, notification.RetryConsumerOpts(notification.RetryGroup, notification.RetryTopic)...)
	if err != nil {
		logger.Error("kafka retry client", "err", err)
		os.Exit(1)
	}

	probes := health.New(
		logger,
		map[string]health.Check{
			"postgres": pool.Ping,
			"kafka":    kafkax.Ping(kafka),
		},
	)

	mux := http.NewServeMux()
	probes.Register(mux)

	// For Prometheus, which scrapes it every few seconds. The gateway never routes it.
	mux.Handle("GET /metrics", promhttp.Handler())

	mux.HandleFunc("/", httpx.NotFound)

	srv := &http.Server{
		Addr: cfg.HTTPAddr,
		Handler: httpx.Chain(
			httpx.Routes(mux),
			httpx.Observe(),
			httpx.RequestID,
			httpx.AccessLog(logger),
			httpx.Recover(logger),
		),
		ReadHeaderTimeout: 5 * time.Second,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Wait for the topics other services make: they may start after us. Not
	// the retry topic: we made it at startup, and the retry group reads it from
	// the start, so even noticing it a moment late loses nothing.
	for _, topic := range notification.Topics {
		if err := kafkax.WaitForTopic(ctx, kafka, topic); err != nil {
			logger.Error("wait for topic", "topic", topic, "err", err)
			os.Exit(1)
		}
	}
	consumerCtx, stopConsumer := context.WithCancel(context.Background())
	var consumer sync.WaitGroup
	consumer.Go(func() {
		if err := notifier.Consume(consumerCtx, kafka); err != nil {
			logger.Error("consume", "err", err)
		}
	})
	consumer.Go(func() {
		if err := notifier.ConsumeRetries(consumerCtx, retryKafka); err != nil {
			logger.Error("consume retries", "err", err)
		}
	})

	go func() {
		logger.Info("notification service listening", "addr", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("server failed", "err", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down service gracefully")

	// Readiness fails first, so load balancers stop sending new requests
	probes.Drain(cfg.DrainDelay)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("http shutdown failed", "err", err)
	}
	logger.Info("server stopped")

	// Stop reading, and commit what was handled. An event cut short is read
	// again, later: at least once. Close then leaves the group, so the other
	// replicas take its partitions at once.
	stopConsumer()
	consumer.Wait()
	kafka.Close()
	retryKafka.Close()
	logger.Info("consumers stopped")

	pool.Close()
	logger.Info("database pool closed")
	// Last, the spans still waiting in the batch, from everything that stopped.
	if err := stopTracing(shutdownCtx); err != nil {
		logger.Error("flush traces", "err", err)
	}
}
