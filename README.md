# payments

A payments backend in Go, built as a set of small services: users sign up, open wallets, deposit money and pay each other, and their own servers hear about it by webhook. Money moves through a double-entry ledger, transfers run as sagas, and events go out through a transactional outbox to Kafka.

## Services

| Service | Port | Role |
|---|---|---|
| `gateway` | 8080 (metrics 9080) | Public API: JWT auth, Redis rate limits, CORS; calls the wallet over gRPC, proxies everything else |
| `auth` | 8082 | Register, login, refresh/logout; signs Ed25519 JWTs |
| `wallet` | 9081 gRPC, 8081 HTTP | Double-entry ledger; wallets, balances, deposits and holds (`Hold`/`Capture`/`Release`) over gRPC; entries, CSV statements and currency conversion over HTTP; reconciles its ledger on a schedule |
| `transfer` | 8083 | Transfer saga: risk check → hold → capture, releasing the hold if capture fails; velocity in Redis |
| `notification` | 8084 | Consumes events, emails users (Mailpit), keeps dead letters |
| `webhook` | 8085 | Users' endpoints; turns transfer events into signed deliveries, retried on a schedule |

Each service owns its own Postgres database (`wallet`, `auth`, `transfer`, `notification`, `webhook`).

## Design highlights

- **Double-entry ledger**: every movement is balanced debits and credits; system accounts are the other side of deposits.
- **Holds**: a transfer first holds the sender's money in a system account, then captures it to the receiver or releases it back. A hold is placed only in a wallet its user owns, and a capture re-reads the receiver under lock, so a wallet frozen meanwhile isn't paid.
- **Sagas**: transfers follow a state machine (`pending → funds_held → completed`, or `in_review` while a person decides, or `failed` / `compensating → reversed`). See [docs/transfer-state-machine.md](docs/transfer-state-machine.md).
- **Risk check**: before the hold, rules score each transfer allow, review or deny (any deny wins). Velocity, how many transfers and how much a user sent lately, comes from one Lua script in Redis, so concurrent transfers count atomically. A reviewed transfer waits in `in_review` with its money held, until a person approves or rejects it, or 24 h pass and it's rejected. Every decision is logged in `risk_decisions`. Rules in [docs/transfer-state-machine.md](docs/transfer-state-machine.md#risk-rules).
- **Transactional outbox**: events are written in the same DB transaction as the change, then relayed to Kafka, keyed by wallet or transfer so each one's events stay in order: at least once, so consumers skip an event ID they've handled. See [docs/events.md](docs/events.md).
- **Idempotency**: an `Idempotency-Key` on deposits, conversions and transfers, backed by Postgres and Redis: a retry gets the first response back, and the money moves once. A hold's ID is its transfer's, so the saga can retry every step.
- **Webhooks**: one delivery row per event per endpoint is both the work queue and the delivery log. Workers claim due rows with `FOR UPDATE SKIP LOCKED` and a one-minute lease, sign them the [Standard Webhooks](https://www.standardwebhooks.com/) way (HMAC-SHA256, `whsec_` secrets), and retry failures with backoff and jitter until they give up; users can replay. Endpoints can't point inside our network: the URL is checked when registered, and every connection's address after DNS. See [docs/webhooks.md](docs/webhooks.md).
- **Currency conversion**: a quote prices it, exactly (rates in integer ten-billionths, `math/big`, one rounding, never in the user's favour), and is spent once. The conversion posts through the house's `fx` account in each currency, so each currency balances on its own. See [docs/fx.md](docs/fx.md).
- **Mutual TLS**: every call between our services is over mTLS, with a certificate from our CA naming each side. The name decides who may call what, per gRPC service or internal route; being inside the network proves nothing. See [docs/mtls.md](docs/mtls.md).
- **Database roles**: each database has an owner, which migrations run as, and an app role, which the service runs as: rows only, never the schema, and its own database only. The wallet's can't update or delete ledger rows. See [docs/database-roles.md](docs/database-roles.md).
- **Performance**: a wallet's entries are indexed by `(account_id, created_at, id)`, so statements read just their rows in order; long reports take connections from a pool of their own, so month end never starves transfers; and the gateway, wallet and transfer serve Go's profiler, over mTLS, to the `ops` certificate only. See [docs/performance.md](docs/performance.md).
- **Scheduled jobs**: replicas campaign for a Postgres advisory lock; the leader runs the jobs, and `UNIQUE (job, slot)` in `job_runs` makes each slot run once. See [docs/scheduled-jobs.md](docs/scheduled-jobs.md).
- **Reconciliation**: every night the wallet checks its ledger's invariants, in one snapshot: debits equal credits overall and in each transaction, no wallet overdrawn, the holds account matching the open holds, the outbox keeping up. Findings go to `job_runs`, the log, and a Grafana panel that turns red; `make reconciliation` lists them.
- **Statements**: a wallet's entries for a period stream out as CSV, a page at a time from one snapshot, with a running balance. An error after the first bytes drops the connection, so a statement is never silently short. Text that would run as a spreadsheet formula is escaped. Finance gets a trial balance per currency, on an internal route.
- **Observability**: OpenTelemetry traces across HTTP, gRPC, Postgres, the outbox and Kafka (Jaeger); Prometheus metrics; a provisioned Grafana dashboard; JSON logs carrying each trace's ID. See [docs/observability.md](docs/observability.md).
- **Kubernetes**: a Helm chart runs each service as two replicas on different nodes, rolled one pod at a time, migrated first by an init container, with keys and certificates mounted from Secrets. gRPC to the wallet balances over every pod through a headless Service; the wallet autoscales on CPU; only our pods may reach Postgres, Redis and Kafka. It runs locally in kind. See [docs/kubernetes.md](docs/kubernetes.md).

## Stack

Go · PostgreSQL · Redis · Kafka · gRPC/protobuf (buf) · sqlc · golang-migrate · OpenTelemetry · Prometheus · Grafana · Jaeger · Mailpit · Kubernetes (kind) · Helm

## Getting started

Requires Go, Docker, `openssl`; `migrate` to run services outside Docker; `sqlc` and `buf` only to regenerate code.

```sh
make keys                     # Ed25519 key pair for JWTs, in secrets/
make certs                    # mTLS certificates for each service, in secrets/tls/, for a week
```

Then either run everything in Docker, each service from its image, after its migration:

```sh
docker compose --profile app up -d --build --wait
```

Or only the infrastructure in Docker, and the services from source:

```sh
docker compose up -d          # Postgres, Redis, Kafka, Mailpit, Jaeger, Prometheus, Grafana

for s in wallet auth transfer notification webhook; do make migrate-up SERVICE=$s; done

# one terminal each
make run-auth
make run-wallet
make run-transfer
make run-notification
make run-webhook
make run-gateway
```

Or on Kubernetes, in a local kind cluster: the steps are in [docs/kubernetes.md](docs/kubernetes.md#from-nothing), ending in `make images deploy`.

Only one of these at once: they want the same ports. The Postgres init script creates the databases only with a new volume; on an older one, `docker exec payments-postgres psql -U payments -c 'CREATE DATABASE webhook'`.

Then send the requests in [api/gateway.http](api/gateway.http), [api/transfer.http](api/transfer.http) or [api/reports.http](api/reports.http) in order (register, log in, open a wallet, deposit, pay someone), or run `scripts/traffic.sh` for steady load.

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
GET  /v1/wallets/{id}/entries?limit=20&cursor=…                     # newest first, a page at a time
GET  /v1/wallets/{id}/statement.csv?from=yyyy-mm-dd&to=yyyy-mm-dd   # up to a year, UTC days
POST /v1/transfers
GET  /v1/transfers/{id}
POST /v1/fx/quotes                          # sell_amount or buy_amount
POST /v1/fx/conversions                     # {quote_id}, spends the quote once
POST /internal/transfers/{id}/approve | reject   # reviewers, on the transfer service (8083), not the gateway
GET  /internal/trial-balance.csv?date=yyyy-mm-dd  # finance, on the wallet (8081), not the gateway
POST   /v1/webhooks/endpoints               # returns the signing secret, once
GET    /v1/webhooks/endpoints
DELETE /v1/webhooks/endpoints/{id}
GET    /v1/webhooks/deliveries?endpoint={id}
POST   /v1/webhooks/deliveries/{id}/replay
```

Endpoints subscribe to `transfer.completed.v1`, `transfer.failed.v1` and `transfer.review_required.v1`. Each delivery is a POST with `Webhook-Id` (the event's ID: the receiving server dedupes on it), `Webhook-Timestamp` and `Webhook-Signature: v1,<base64 HMAC-SHA256 of id.timestamp.body>`; any 2xx is a success.

Amounts are integers in minor units (cents).

## Trying webhooks

1. Send *Log in* and *Register an endpoint* in [api/webhooks.http](api/webhooks.http), with the URL of a server you run. The response holds the endpoint's `secret`, to verify signatures with.
2. Pay Bob from [api/transfer.http](api/transfer.http). *The delivery log* shows the delivery, `succeeded` once your server answers 2xx. Only transfers after the endpoint was registered are delivered.
3. Stop your server and pay again: the delivery fails, and is retried. *Replay the latest delivery* sends it again at once, with the whole schedule ahead.

The default schedule waits 5 s, 5 min, 30 min, 2 h, 5 h, 10 h and 10 h before giving up. For a faster one, set it when the service starts: `WEBHOOK_RETRY_SCHEDULE=5s,10s,20s,40s docker compose --profile app up -d webhook`. The last request in the file shows an endpoint the API refuses: one aimed at the cloud's metadata service.

## Trying the risk check

[api/risk.http](api/risk.http) runs on its own: Alice pays Bob a small amount (allowed), Bob sends a burst of dollars until velocity denies him (`risk_declined`), and Alice sends two large transfers that go to review, one approved and one rejected, with her balance showing the held money. Limits are set by `TRANSFER_RISK_*` variables (see `cmd/transfer/config.go`).

## Development

```sh
make test                     # unit tests only, no Docker
make test-integration         # every test, each package on its own throwaway containers (testcontainers)
make test-race                # every test, under the race detector
make test-integration PKGS=./internal/wallet TESTFLAGS='-run Hold'
make cover                    # coverage report
make loadtest                 # k6 load test of transfers, against the running services
make generate                 # sqlc + buf lint + buf generate
make migrate-new SERVICE=wallet name=add_x
make dead-letters             # failed notifications
make replay-dead-letters
make reconciliation          # what the last ledger reconciliation found
```

CI ([.github/workflows/ci.yml](.github/workflows/ci.yml)) runs on every pull request and push to main: `go vet`, staticcheck and buf lint (with breaking-change checks on pull requests), the unit and race tests, and the load test against the whole stack in Compose. Only then does it build each service's image, and push it to GHCR from main. More in [docs/build-and-ci.md](docs/build-and-ci.md).

`make chaos-up`, then `go run ./cmd/chaos -faults chaos/gameday.sh`, runs a game day: transfers while services crash, Kafka stops and the network to the wallet slows and breaks, then checks that every cent is where it should be. See [docs/chaos.md](docs/chaos.md).

Integration tests need only Docker running, not `docker compose`. The load test needs every service up, and the gateway's IP limit raised for its setup: `GATEWAY_IP_LIMIT=1000 make run-gateway`. Fuzz the cursor decoder with `go test -short -run '^$' -fuzz FuzzDecodeCursor -fuzztime 30s ./internal/wallet`. More in [docs/testing.md](docs/testing.md).

## Layout

```
cmd/            one main package per service
internal/       service code; internal/platform holds shared pieces (outbox, idempotency, telemetry, httpx, grpcx…)
proto/, gen/    wallet gRPC contract and generated code
db/<service>/   migrations and sqlc queries
loadtest/       k6 scripts
deploy/         Postgres init, Prometheus and Grafana config; kind cluster and infrastructure; Helm chart
api/            .http requests to send from your editor
docs/           design notes
.github/        CI
```
