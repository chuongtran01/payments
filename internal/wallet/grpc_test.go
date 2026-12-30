package wallet_test

import (
	"context"
	"crypto/ed25519"
	"log/slog"
	"net"
	"slices"
	"testing"
	"time"

	walletv1 "github.com/chuongtran01/payments/gen/wallet/v1"
	"github.com/chuongtran01/payments/internal/auth"
	"github.com/chuongtran01/payments/internal/platform/authn"
	"github.com/chuongtran01/payments/internal/platform/grpcx"
	"github.com/chuongtran01/payments/internal/platform/idempotency"
	"github.com/chuongtran01/payments/internal/wallet"
	"github.com/chuongtran01/payments/internal/wallet/walletclient"
	"github.com/google/uuid"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// grpcEnv is the wallet's gRPC API, served in memory, the way main wires it.
type grpcEnv struct {
	svc    *wallet.Service
	client *walletclient.Client
	health healthpb.HealthClient
	signer *auth.Signer // issues access tokens the server accepts
}

func newGRPC(t *testing.T) grpcEnv {
	t.Helper()
	pool := newPool(t)
	svc := wallet.NewService(wallet.NewStore(pool))
	pub, key, _ := ed25519.GenerateKey(nil)
	// The real server, with every interceptor, on a bufconn listener: an
	// in-memory network, so no ports and no flaky timing.
	srv := grpcx.NewServer(
		slog.New(slog.DiscardHandler),
		insecure.NewCredentials(),
		authn.NewVerifier(pub).UnaryInterceptor(healthpb.Health_ServiceDesc.ServiceName),
	)
	walletv1.RegisterWalletServiceServer(srv, wallet.NewGRPCServer(svc, idempotency.NewStore(pool, nil)))
	healthpb.RegisterHealthServer(srv, health.NewServer())
	lis := bufconn.Listen(1 << 20)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	// The real client, dialing the listener instead of the network.
	dial := grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return lis.DialContext(ctx)
	})
	client, err := walletclient.New("passthrough:///bufconn", insecure.NewCredentials(), 5*time.Second, dial)
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	t.Cleanup(func() { client.Close() })
	// And a bare connection, without a token, the way a load balancer checks.
	conn, err := grpc.NewClient("passthrough:///bufconn", dial,
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("health client: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	return grpcEnv{svc, client, healthpb.NewHealthClient(conn), auth.NewSigner(key, time.Minute)}
}

// user returns a context that sends an access token for a new user.
func (e grpcEnv) user(t *testing.T) context.Context {
	t.Helper()
	token, err := e.signer.Issue(uuid.New(), time.Now())
	if err != nil {
		t.Fatalf("issue token: %v", err)
	}
	return authn.WithToken(t.Context(), token)
}

// balance returns the wallet's balance, as its owner reads it.
func (e grpcEnv) balance(t *testing.T, ctx context.Context, wallet string) int64 {
	t.Helper()
	resp, err := e.client.GetBalance(ctx, &walletv1.GetBalanceRequest{WalletId: wallet})
	if err != nil {
		t.Fatalf("balance: %v", err)
	}
	return resp.GetBalance().GetAmountMinor()
}

// as returns a context that sends an access token for the wallet's owner.
func (e grpcEnv) as(t *testing.T, wallet uuid.UUID) context.Context {
	t.Helper()
	w, err := e.svc.Wallet(t.Context(), wallet)
	if err != nil {
		t.Fatalf("wallet: %v", err)
	}
	token, err := e.signer.Issue(*w.OwnerID, time.Now())
	if err != nil {
		t.Fatalf("issue token: %v", err)
	}
	return authn.WithToken(t.Context(), token)
}
func TestGRPCAuth(t *testing.T) {
	t.Parallel()
	env := newGRPC(t)
	mine, theirs := newWallet(t, env.svc, 0), newWallet(t, env.svc, 0)

	tests := []struct {
		name string
		ctx  context.Context
		code codes.Code
	}{
		{"no token", t.Context(), codes.Unauthenticated},
		{"not a token", authn.WithToken(t.Context(), "hello"), codes.Unauthenticated},
		{"valid token", env.as(t, mine), codes.OK},
		{"someone else's wallet", env.as(t, theirs), codes.NotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := env.client.GetBalance(tt.ctx, &walletv1.GetBalanceRequest{WalletId: mine.String()})
			if got := status.Code(err); got != tt.code {
				t.Errorf("code = %s, want %s (%v)", got, tt.code, err)
			}
		})
	}
	// Health checks are public: load balancers have no token.
	resp, err := env.health.Check(t.Context(), &healthpb.HealthCheckRequest{})
	if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Errorf("health = %v, %v; want SERVING", resp, err)
	}
}
func TestGRPCErrors(t *testing.T) {
	t.Parallel()
	env := newGRPC(t)
	alice := newWallet(t, env.svc, 0)
	ctx := env.as(t, alice)

	deposit := func(key string, amount int64) *walletv1.DepositRequest {
		return &walletv1.DepositRequest{IdempotencyKey: key, WalletId: alice.String(),
			Amount: &walletv1.Money{AmountMinor: amount, Currency: "USD"}}
	}
	_, err := env.client.GetBalance(ctx, &walletv1.GetBalanceRequest{WalletId: uuid.NewString()})
	expect(t, "unknown wallet", err, codes.NotFound, "")
	_, err = env.client.GetBalance(ctx, &walletv1.GetBalanceRequest{WalletId: "42"})
	expect(t, "malformed ID", err, codes.InvalidArgument, "wallet_id")
	_, err = env.client.Deposit(ctx, deposit("", 100))
	expect(t, "no idempotency key", err, codes.InvalidArgument, "idempotency_key")
	// A retry with the same key replays the first response, and says so.
	key := uuid.NewString()
	first, err := env.client.Deposit(ctx, deposit(key, 600))
	if err != nil {
		t.Fatalf("deposit: %v", err)
	}
	var header metadata.MD
	again, err := env.client.Deposit(ctx, deposit(key, 600), grpc.Header(&header))
	if err != nil || again.GetTransactionId() != first.GetTransactionId() {
		t.Fatalf("retry = %v, %v; want transaction %s", again, err, first.GetTransactionId())
	}
	if got := header.Get("idempotent-replayed"); !slices.Equal(got, []string{"true"}) {
		t.Errorf("idempotent-replayed = %v, want [true]", got)
	}
	_, err = env.client.Deposit(ctx, deposit(key, 700))
	expect(t, "key reused", err, codes.FailedPrecondition, "")
}

func TestCreateWallet(t *testing.T) {
	t.Parallel()
	env := newGRPC(t)
	ctx := env.user(t)
	// The rows run in order: the duplicate needs the wallet from the first.
	tests := []struct {
		name     string
		currency string
		code     codes.Code
	}{
		{"created", "USD", codes.OK},
		{"one per currency", "USD", codes.AlreadyExists},
		{"another currency", "JPY", codes.OK},
		{"lowercase currency", "usd", codes.InvalidArgument},
		{"unsupported currency", "XYZ", codes.InvalidArgument},
	}
	for _, tt := range tests {
		_, err := env.client.CreateWallet(ctx, &walletv1.CreateWalletRequest{Currency: tt.currency})
		expect(t, tt.name, err, tt.code, "")
	}
}

func TestDeposit(t *testing.T) {
	t.Parallel()
	env := newGRPC(t)
	alice, theirs := newWallet(t, env.svc, 0), newWallet(t, env.svc, 0)
	ctx := env.as(t, alice)
	usd := func(amount int64) *walletv1.Money { return &walletv1.Money{AmountMinor: amount, Currency: "USD"} }
	tests := []struct {
		name   string
		wallet string
		amount *walletv1.Money
		code   codes.Code
	}{
		{"deposited", alice.String(), usd(2500), codes.OK},
		{"zero", alice.String(), usd(0), codes.InvalidArgument},
		{"negative", alice.String(), usd(-2500), codes.InvalidArgument},
		{"over the maximum", alice.String(), usd(100_000_001), codes.InvalidArgument},
		{"wrong currency", alice.String(), &walletv1.Money{AmountMinor: 2500, Currency: "EUR"}, codes.InvalidArgument},
		{"unknown wallet", uuid.NewString(), usd(2500), codes.NotFound},
		{"someone else's wallet", theirs.String(), usd(2500), codes.NotFound},
	}
	for _, tt := range tests {
		_, err := env.client.Deposit(ctx, &walletv1.DepositRequest{
			IdempotencyKey: uuid.NewString(), WalletId: tt.wallet, Amount: tt.amount,
		})
		expect(t, tt.name, err, tt.code, "")
	}
	// Only the first deposit was valid, so only it may have moved money.
	if got := env.balance(t, ctx, alice.String()); got != 2500 {
		t.Errorf("balance = %d, want 2500", got)
	}
}

func TestDepositRetryStorm(t *testing.T) {
	t.Parallel()
	env := newGRPC(t)
	alice := newWallet(t, env.svc, 0)
	ctx := env.as(t, alice)
	// One deposit, sent twenty times at once with the same key: a client that
	// retries in a panic. The client itself retries ABORTED, a key in use.
	req := &walletv1.DepositRequest{
		IdempotencyKey: uuid.NewString(), WalletId: alice.String(),
		Amount: &walletv1.Money{AmountMinor: 100, Currency: "USD"},
	}
	ids := make(chan string, 20)
	errs := concurrently(20, func() error {
		resp, err := env.client.Deposit(ctx, req)
		if err == nil {
			ids <- resp.GetTransactionId()
		}
		return err
	})
	close(ids)
	refused := 0
	for _, err := range errs {
		if err == nil {
			continue
		}
		if status.Code(err) != codes.Aborted {
			t.Fatalf("deposit: %v", err)
		}
		refused++ // still in use after the client's retries
	}
	// Every success is the same deposit, replayed.
	seen := make(map[string]bool)
	for id := range ids {
		seen[id] = true
	}
	t.Logf("%d succeeded, %d refused as in progress", 20-refused, refused)
	if len(seen) != 1 {
		t.Errorf("%d different transactions, want 1", len(seen))
	}
	// And the money arrived once: one dollar, not twenty.
	if got := env.balance(t, ctx, alice.String()); got != 100 {
		t.Errorf("balance = %d, want 100", got)
	}
}

// expect checks that err is a status with the code, and with a detail that
// names detail: the field of a BadRequest, or the reason of an ErrorInfo.
func expect(t *testing.T, name string, err error, code codes.Code, detail string) {
	t.Helper()
	s := status.Convert(err)
	if s.Code() != code {
		t.Errorf("%s: code = %s, want %s (%v)", name, s.Code(), code, err)
		return
	}
	if detail == "" {
		return
	}
	for _, d := range s.Details() {
		switch d := d.(type) {
		case *errdetails.BadRequest:
			if d.GetFieldViolations()[0].GetField() == detail {
				return
			}
		case *errdetails.ErrorInfo:
			if d.GetReason() == detail {
				return
			}
		}
	}
	t.Errorf("%s: details = %v, want %q", name, s.Details(), detail)
}
