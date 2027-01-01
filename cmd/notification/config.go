package main

import (
	"log/slog"
	"time"

	"github.com/chuongtran01/payments/internal/platform/config"
	"github.com/chuongtran01/payments/internal/platform/kafkax"
	"github.com/chuongtran01/payments/internal/platform/logging"
)

// Config is everything the transfer service reads from its environment.
type Config struct {
	Env             string // development or production
	HTTPAddr        string
	ShutdownTimeout time.Duration
	DrainDelay      time.Duration
	LogLevel        slog.Level
	LogFormat       string
	DatabaseURL     string
	DBMaxConns      int
	KafkaBrokers    []string
	KafkaReplicas   int
	AuthURL         string
	SMTPAddr        string
	TLSDir          string
}

// loadConfig reads the configuration. Everything has a sensible default except
// secrets, and every missing or invalid variable is reported at once.
func loadConfig(env *config.Env) (Config, error) {
	c := Config{
		Env:             env.OneOf("APP_ENV", "development", "development", "production"),
		HTTPAddr:        env.String("NOTIFICATION_HTTP_ADDR", ":8084"),
		ShutdownTimeout: env.Duration("NOTIFICATION_SHUTDOWN_TIMEOUT", 10*time.Second),
		DrainDelay:      env.Duration("NOTIFICATION_DRAIN_DELAY", 0),
		LogLevel:        config.Parse(env, "LOG_LEVEL", slog.LevelInfo, logging.ParseLevel),
		DatabaseURL:     env.Required("NOTIFICATION_DATABASE_URL"),
		DBMaxConns:      env.Int("NOTIFICATION_DB_MAX_CONNS", 10),
		KafkaBrokers:    config.Parse(env, "NOTIFICATION_KAFKA_BROKERS", []string{"localhost:9092"}, kafkax.ParseBrokers),
		KafkaReplicas:   env.Int("NOTIFICATION_KAFKA_REPLICAS", 1),
		AuthURL:         env.String("NOTIFICATION_AUTH_URL", "https://auth:9082"),
		SMTPAddr:        env.String("NOTIFICATION_SMTP_ADDR", "localhost:1025"),
		TLSDir:          env.String("NOTIFICATION_TLS_DIR", "/secrets/tls/notification"),
	}
	// Text logs for humans in development, JSON for log collectors in production.
	format := "text"
	if c.Env == "production" {
		format = "json"
	}
	c.LogFormat = env.OneOf("LOG_FORMAT", format, "text", "json")

	if c.DBMaxConns < 1 || c.DBMaxConns > 100 {
		env.Invalid("NOTIFICATION_DB_MAX_CONNS", "must be between 1 and 100")
	}
	if c.KafkaReplicas < 1 || c.KafkaReplicas > 5 {
		env.Invalid("NOTIFICATION_KAFKA_REPLICAS", "must be between 1 and 5")
	}

	return c, env.Err()
}
