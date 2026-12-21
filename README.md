# payments

A payments backend in Go, built as a set of small services: users sign up, open wallets, deposit money and pay each other. Money moves through a double-entry ledger, transfers run as sagas, and events go out through a transactional outbox to NATS JetStream.

## Services

| Service | Port | Role |
|---|---|---|
| `gateway` | 8080 (metrics 9080) | Public API: JWT auth, Redis rate limits, CORS; proxies to auth/transfer, calls wallet over gRPC |
| `auth` | 8082 | Register, login, refresh/logout; signs Ed25519 JWTs |
| `wallet` | 8081 HTTP, 9081 gRPC | Double-entry ledger, wallets, deposits, holds (`Hold`/`Capture`/`Release`) |
| `transfer` | 8083 | Transfer saga: hold → capture, releasing the hold if capture fails |
| `notification` | 8084 | Consumes events, emails users (Mailpit), keeps dead letters |
| `eventlog` | – | Dev tool: prints wallet events from JetStream |

Each service owns its own Postgres database (`wallet`, `auth`, `transfer`, `notification`).

## Design highlights

- **Double-entry ledger**: every movement is balanced debits and credits; system accounts are the other side of deposits.
- **Sagas**: transfers follow a state machine (`pending → funds_held → completed`, or `failed` / `compensating → reversed`). See [docs/transfer-state-machine.md](docs/transfer-state-machine.md).
- **Transactional outbox**: events are written in the same DB transaction as the change, then relayed to NATS.
- **Idempotency**: `Idempotency-Key` header on deposits and transfers, backed by Postgres and Redis.
- **Observability**: OpenTelemetry traces across HTTP, gRPC, Postgres, the outbox and NATS (Jaeger); Prometheus metrics; a provisioned Grafana dashboard.

## Stack

Go · PostgreSQL · Redis · NATS JetStream · gRPC/protobuf (buf) · sqlc · golang-migrate · OpenTelemetry · Prometheus · Grafana · Jaeger · Mailpit

## Getting started

Requires Go, Docker, `migrate`, `openssl`; `sqlc` and `buf` only to regenerate code.

```sh
docker compose up -d          # Postgres, Redis, NATS, Mailpit, Jaeger, Prometheus, Grafana
make keys                     # Ed25519 key pair for JWTs, in secrets/

for s in wallet auth transfer notification; do make migrate-up SERVICE=$s; done

# one terminal each
make run-auth
make run-wallet
make run-transfer
make run-notification
make run-gateway
```

Then send the requests in [api/gateway.http](api/gateway.http) in order (register, log in, open a wallet, deposit, pay someone), or run `scripts/traffic.sh` for steady load.

| UI | URL |
|---|---|
| Grafana | http://localhost:3000 |
| Jaeger | http://localhost:16686 |
| Prometheus | http://localhost:9090 |
| Mailpit | http://localhost:8025 |

## API

```
POST /v1/auth/register | login | refresh | logout
GET  /v1/auth/me
POST /v1/wallets
GET  /v1/wallets/{id}
GET  /v1/wallets/{id}/balance
POST /v1/wallets/{id}/deposits
POST /v1/transfers
GET  /v1/transfers/{id}
```

Amounts are integers in minor units (cents).

## Development

```sh
make test                     # unit tests only, no Docker
make test-integration         # every test, each package on its own throwaway containers (testcontainers)
make test-race                # every test, under the race detector
make test-integration PKGS=./internal/wallet TESTFLAGS='-run Transfer'
make cover                    # coverage report
make load-test                # k6 load test of transfers, against the running services
make generate                 # sqlc + buf lint + buf generate
make migrate-new SERVICE=wallet name=add_x
make dead-letters             # failed notifications
make replay-dead-letters
```

Integration tests need only Docker running, not `docker compose`. The load test needs every service up, and the gateway's IP limit raised for its setup: `GATEWAY_IP_LIMIT=1000 make run-gateway`. Fuzz the cursor decoder with `go test -short -run '^$' -fuzz FuzzDecodeCursor -fuzztime 30s ./internal/wallet`.

## Layout

```
cmd/            one main package per service
internal/       service code; internal/platform holds shared pieces (outbox, idempotency, telemetry, httpx, grpcx…)
proto/, gen/    wallet gRPC contract and generated code
db/<service>/   migrations and sqlc queries
loadtest/       k6 scripts
deploy/         Postgres init, Prometheus and Grafana config
docs/           design notes
```
