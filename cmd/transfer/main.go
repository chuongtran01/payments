package main

import (
	"context"
	"crypto/tls"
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
	"github.com/chuongtran01/payments/internal/fx"
	"github.com/chuongtran01/payments/internal/platform/authn"
	"github.com/chuongtran01/payments/internal/platform/config"
	"github.com/chuongtran01/payments/internal/platform/debug"
	"github.com/chuongtran01/payments/internal/platform/health"
	"github.com/chuongtran01/payments/internal/platform/httpx"
	"github.com/chuongtran01/payments/internal/platform/kafkax"
	"github.com/chuongtran01/payments/internal/platform/logging"
	"github.com/chuongtran01/payments/internal/platform/mtls"
	"github.com/chuongtran01/payments/internal/platform/natsx"
	"github.com/chuongtran01/payments/internal/platform/outbox"
	"github.com/chuongtran01/payments/internal/platform/postgres"
	"github.com/chuongtran01/payments/internal/platform/redis"
	"github.com/chuongtran01/payments/internal/platform/telemetry"
	"github.com/chuongtran01/payments/internal/transfer"
	"github.com/chuongtran01/payments/internal/transfer/risk"
	"github.com/chuongtran01/payments/internal/transfer/transferevents"
	"github.com/chuongtran01/payments/internal/wallet/walletclient"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc/credentials"
)

// version is stamped at build time: go build -ldflags "-X main.version=v1.2.3".
var version = "dev"

func main() {
	healthcheck := flag.Bool("healthcheck", false, "exit 0 if the service is ready: for Docker")
	migrate := flag.Bool("migrate", false, "apply the database migrations, and exit")
	flag.Parse()

	cfg, err := loadConfig(config.New(os.LookupEnv))
	if err != nil {
		// There's no logger yet: its settings are part of the configuration.
		fmt.Fprintln(os.Stderr, "transfer:", err)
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
		Service: "transfer",
		Version: version,
		Level:   cfg.LogLevel,
		Format:  cfg.LogFormat,
	})
	// Code that logs through the slog package functions gets our logger too.
	slog.SetDefault(logger)
	logger.Info("starting", "env", cfg.Env, "log_level", cfg.LogLevel.String())

	// Apply migrations then exit. One-shot step before a new version starts, in Compose, and in Kubernetes
	if *migrate {
		version, err := postgres.Migrate(cfg.DatabaseURL, db.Migrations("transfer"))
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
		telemetry.Options{Service: "transfer", Version: version, Env: cfg.Env},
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
	outbox.RegisterMetrics(pool)
	postgres.RegisterMetrics("main", pool)

	nc, err := natsx.Connect(cfg.NATSURL, "transfer", logger)
	if err != nil {
		logger.Error("connect to nats", "err", err)
		os.Exit(1)
	}
	logger.Info("connected to nats", "url", nc.ConnectedUrl())
	js, err := jetstream.New(nc)
	if err != nil {
		logger.Error("jetstream", "err", err)
		os.Exit(1)
	}

	stream := transferevents.StreamConfig(cfg.NATSReplicas)
	if err := natsx.EnsureStream(context.Background(), js, stream); err != nil {
		logger.Error("create stream", "err", err)
		os.Exit(1)
	}

	// Kafka too, while we move from NATS: the relay publishes to both.
	kafka, err := kafkax.NewClient(cfg.KafkaBrokers, "transfer", logger)
	if err != nil {
		logger.Error("kafka client", "err", err)
		os.Exit(1)
	}
	if err := kafkax.EnsureTopic(context.Background(), kafka, transferevents.TopicConfig(int16(cfg.KafkaReplicas))); err != nil {
		logger.Error("create topic", "err", err)
		os.Exit(1)
	}

	pub, err := authn.ReadPublicKey(cfg.PublicKeyFile)
	if err != nil {
		logger.Error("read auth public key", "err", err)
		os.Exit(1)
	}
	verifier := authn.NewVerifier(pub)

	// Our certificate, and our CA's: for mTLS with our other services
	certs, err := mtls.Load(cfg.TLSDir)
	if err != nil {
		logger.Error("load certificiates", "err", err)
		os.Exit(1)
	}

	// wallet's GRPC API, over mTLS. Each call gets 3s, retires included
	creds := credentials.NewTLS(certs.Client("wallet"))
	wallet, err := walletclient.New(cfg.WalletAddr, creds, 3*time.Second)
	if err != nil {
		logger.Error("wallet client", "err", err)
		os.Exit(1)
	}

	// Redis keeps the velocity check
	rdb, err := redis.NewClient(cfg.RedisURL)
	if err != nil {
		logger.Error("redis", "err", err)
		os.Exit(1)
	}

	rates, err := fx.DevRates(cfg.Env)
	if err != nil {
		logger.Error("fx rates", "err", err)
		os.Exit(1)
	}

	probes := health.New(
		logger,
		map[string]health.Check{
			"postgres": pool.Ping,
		},
	)

	mux := http.NewServeMux()
	probes.Register(mux)

	// For Prometheus, which scrapes it every few seconds. The gateway never routes it.
	mux.Handle("GET /metrics", promhttp.Handler())

	store := transfer.NewStore(pool)
	store.ReviewTimeout = cfg.ReviewTimeout

	engine := risk.NewEngine(risk.Rules(cfg.Risk)...)
	velocity := risk.NewVelocity(rdb, cfg.Risk.CountWindow, cfg.Risk.AmountWindow)
	screener := transfer.NewRiskScreener(engine, velocity, wallet, store, rates, logger)

	orchestrator := transfer.NewOrchestrator(store, transfer.NewWallet(wallet), screener, logger)

	// The wallet API, and a JSON 404 for everything else
	api := http.NewServeMux()
	handler := transfer.NewHandler(store, orchestrator.Wake)
	handler.Register(api)
	api.HandleFunc("/", httpx.NotFound)
	mux.Handle("/v1/", verifier.Require(httpx.Routes(api)))

	// Review API, over mTLS: only ops may call it
	internal := http.NewServeMux()
	handler.RegisterInternal(internal)
	internal.HandleFunc("/", httpx.NotFound)
	mux.Handle("/internal/", httpx.Chain(httpx.Routes(internal),
		mtls.Allow("ops"),
		verifier.Require,
		authn.RequireRole("reviewer")),
	)

	// Go's profiler, for our ops tools: their certificate, and no reviewer
	mux.Handle("/internal/debug/", mtls.Allow("ops")(debug.Handler()))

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

	// The orchestrator and the relay have contexts of their own: they keep
	// working while the server drains, and stop after it, in that order.
	orchCtx, stopOrch := context.WithCancel(context.Background())
	relayCtx, stopRelay := context.WithCancel(context.Background())

	var orch, relay sync.WaitGroup
	orch.Go(func() { orchestrator.Run(orchCtx) })
	relay.Go(func() { outbox.NewRelay(pool, js, kafka, transferevents.Topic, logger).Run(relayCtx) })

	go func() {
		logger.Info("transfer service listening", "addr", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("server failed", "err", err)
			os.Exit(1)
		}
	}()

	// Internal port: same routes, over mTLS. Only what comes in through it gets past mtls.Allow
	go func() {
		lis, err := tls.Listen("tcp", cfg.InternalAddr, certs.Server())
		if err == nil {
			err = srv.Serve(lis)
		}
		if !errors.Is(err, http.ErrServerClosed) {
			logger.Error("internal server failed", "err", err)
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

	// Steps in flight finish, and are written down. Then the relay publishes
	// the events they wrote. Anything left over goes out on the next start.
	stopOrch()
	orch.Wait()
	stopRelay()
	relay.Wait()
	logger.Info("orchestrator and outbox relay stopped")

	wallet.Close()
	rdb.Close()
	nc.Close()
	kafka.Close()
	pool.Close()
	logger.Info("wallet client, redis, nats, kafka and database pool closed")
	// Last, the spans still waiting in the batch, from everything that stopped.
	if err := stopTracing(shutdownCtx); err != nil {
		logger.Error("flush traces", "err", err)
	}
}
