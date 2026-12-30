package gateway

import (
	"context"
	"log/slog"
	"net/http"
	"net/url"
	"time"

	"github.com/chuongtran01/payments/internal/platform/authn"
	"github.com/chuongtran01/payments/internal/platform/httpx"
	"github.com/chuongtran01/payments/internal/wallet/walletclient"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

type Config struct {
	AuthURL     *url.URL
	TransferURL *url.URL
	WebhookURL  *url.URL
	WalletAPI   *url.URL
	Wallet      *walletclient.Client
	Verifier    *authn.Verifier
	Redis       *redis.Client // rate limiter's bucket
	IPLimit     int           // requests per minute from one IP address, to public routes
	UserLimit   int           // requests per minute from one user
	Origins     []string      // browser apps that may call us
	Logger      *slog.Logger
}

const (
	authTimeout     = 5 * time.Second // Auth needs to hash password
	walletTimeout   = 3 * time.Second
	transferTimeout = 3 * time.Second
	webhookTimeout  = 3 * time.Second
	reportTimeout   = 1 * time.Minute
)

func New(cfg Config) http.Handler {
	byIP := NewLimiter(cfg.Redis, cfg.IPLimit, time.Minute).Middleware(clientIP)
	byUser := NewLimiter(cfg.Redis, cfg.UserLimit, time.Minute).Middleware(userID)

	// Public routes are limited per IP. Private ones need a token first
	public := func(d time.Duration, h http.Handler) http.Handler {
		return httpx.Chain(h, byIP, timeout(d))
	}
	private := func(d time.Duration, h http.Handler) http.Handler {
		return httpx.Chain(h, cfg.Verifier.Require, byUser, timeout(d))
	}

	// Services only users call are proxied as REST; services other services call too speak gRPC.
	mux := http.NewServeMux()

	auth := newProxy(cfg.AuthURL)
	mux.Handle("POST /v1/auth/register", public(authTimeout, auth))
	mux.Handle("POST /v1/auth/login", public(authTimeout, auth))
	mux.Handle("POST /v1/auth/refresh", public(authTimeout, auth))
	mux.Handle("/v1/auth/", private(authTimeout, auth))

	wallet := &walletAPI{client: cfg.Wallet}
	mux.Handle("POST /v1/wallets", private(walletTimeout, rpc(wallet.create)))
	mux.Handle("GET /v1/wallets/{id}", private(walletTimeout, rpc(wallet.get)))
	mux.Handle("GET /v1/wallets/{id}/balance", private(walletTimeout, rpc(wallet.balance)))
	mux.Handle("POST /v1/wallets/{id}/deposits", private(walletTimeout, rpc(wallet.deposit)))
	// Statements are files, not messages: the wallets' REST API streams them
	mux.Handle("GET /v1/wallets/{id}/statement.csv", private(reportTimeout, newProxy(cfg.WalletAPI)))
	// Entries, a page at a time: only users read them, so they stay REST too
	mux.Handle("GET /v1/wallets/{id}/entries", private(walletTimeout, newProxy(cfg.WalletAPI)))

	// Quotes and Conversions: only users call them, so stay REST
	mux.Handle("/v1/fx/", private(walletTimeout, newProxy(cfg.WalletAPI)))

	// Transfers are sagas now: the transfer service runs them.
	transfers := newProxy(cfg.TransferURL)
	mux.Handle("POST /v1/transfers", private(transferTimeout, transfers))
	mux.Handle("GET /v1/transfers/{id}", private(transferTimeout, transfers))

	// Webhook endpoints abd their deliveries: the webhook service checks the rest
	mux.Handle("/v1/webhooks/", private(webhookTimeout, newProxy(cfg.WebhookURL)))

	mux.HandleFunc("/", httpx.NotFound)

	edge := otelhttp.WithPublicEndpointFn(func(r *http.Request) bool { return true })
	return httpx.Chain(
		httpx.Routes(mux),
		httpx.Observe(edge),
		httpx.RequestID,
		httpx.AccessLog(cfg.Logger),
		httpx.Recover(cfg.Logger),
		secureHeaders,
		cors(cfg.Origins),
		limitBody(64<<10),
	)
}

func secureHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Strict-Transport-Security", "max-age=63072000; includeSubDomains")
		next.ServeHTTP(w, r)
	})
}

// timeout gives each request a deadline, which its context carries upstream
func timeout(d time.Duration) httpx.Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx, cancel := context.WithTimeout(r.Context(), d)
			defer cancel()
			r = r.WithContext(ctx)
			next.ServeHTTP(w, r)
		})
	}
}

// limitBody caps request bodies at n bytes. It prevents slowloris attacks.
func limitBody(n int64) httpx.Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			r.Body = http.MaxBytesReader(w, r.Body, n)
			next.ServeHTTP(w, r)
		})
	}
}
