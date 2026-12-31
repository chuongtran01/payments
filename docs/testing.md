# Testing

| Command | Runs | Needs |
|---|---|---|
| `make test` | unit tests (`-short`) | nothing |
| `make test-integration` | every test | Docker |
| `make test-race` | every test, race detector (what CI runs) | Docker |
| `make cover` | every test, HTML coverage report | Docker |
| `make loadtest` | k6 against the running stack | every service up |

Narrow any of them: `make test-integration PKGS=./internal/wallet TESTFLAGS='-run Transfer'`.

## Unit and integration tests

A test that needs a real database, Kafka or Redis starts with:

```go
if testing.Short() {
	t.Skip("integration test")
}
```

so `make test` runs only the rest, in seconds, with no Docker.

## Throwaway containers

Integration tests don't use `docker compose`. Each package starts its own
containers with [testcontainers](https://golang.testcontainers.org/), through
`internal/platform/testkit`, once, in `TestMain`:

```go
var postgresURL string

func TestMain(m *testing.M) {
	testkit.Main(m, func(k *testkit.Kit) {
		postgresURL = k.Postgres("webhook")
	})
}
```

- `k.Postgres(service)` starts `postgres:17-alpine` with that service's
  migrations (`db/<service>/migrations/*.up.sql`, in order) already applied.
  `k.Kafka()` and `k.Redis()` start the others: Kafka returns its brokers'
  addresses, the rest a connection URL.
- The containers live for the package's tests, and are removed after, pass or
  fail. If one fails to start, no test runs.
- Packages run in parallel (`-p 4`), each on its own containers: nothing is
  shared, and nothing touches your Compose stack or its data.
- Tests in a package share its database, so each makes its own rows (fresh
  UUIDs, its own users) instead of assuming an empty table.
- With `-short`, `testkit.Main` starts nothing.
- `-v` shows the containers' logs; they're silent otherwise.

Only Docker must be running. The first run pulls the images.

## Fuzzing

```sh
go test -short -run '^$' -fuzz FuzzDecodeCursor -fuzztime 30s ./internal/wallet
```

Failing inputs are saved under `testdata/fuzz/` and rerun by every `go test`
after.

## Load test

`loadtest/transfer.js` signs up 50 users through the gateway, then ramps to 40
transfers a second and holds there. It fails if more than 1% of transfers fail,
or p95 is over 200 ms (p99 over 500 ms). k6 runs from its Docker image.

```sh
docker compose --profile app up -d --build --wait   # with GATEWAY_IP_LIMIT=1000 set
make loadtest
```

The gateway allows 20 requests a minute per IP by default, and k6 signs everyone
up from one: raise `GATEWAY_IP_LIMIT` first (`GATEWAY_IP_LIMIT=1000 make
run-gateway` outside Docker).

## In CI

Every pull request and push to main runs lint, `make test`, `make test-race`,
and the load test against the whole stack in Compose. Images are built only
after all of them pass.
