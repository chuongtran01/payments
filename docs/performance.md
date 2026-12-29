# Performance

Find what's slow before changing anything, fix that one thing, and measure again. Each step here has its tool: pool metrics and `pg_stat_statements` say where the time goes, a query plan or a profile says why, and a load test or a benchmark proves the fix.

## Finding the cost

| Symptom | Look at |
| --- | --- |
| Requests wait for the database | `db_pool_waits_total`, `db_pool_wait_seconds_total` on `/metrics` |
| A query is slow | `make slow-queries`, then its plan |
| A service burns CPU or memory | a pprof profile |

```sh
curl -s localhost:8081/metrics | grep -E "^db_pool_(waits|wait_seconds)"
make slow-queries   # the slowest queries on average; SELECT pg_stat_statements_reset() starts again
```

`pg_stat_statements` is loaded when Postgres starts (`shared_preload_libraries` in `docker-compose.yml`), and `deploy/postgres/02-extensions.sql` creates it.

## Query plans and indexes

### Reading a plan

`EXPLAIN (ANALYZE, BUFFERS)` runs the query and shows what Postgres did, not what it guessed.

| In the plan | Means |
| --- | --- |
| `Seq Scan` · `Index Scan` · `Index Only Scan` | read the whole table · follow an index to each row · answer from the index alone |
| `Bitmap Heap Scan` | collect matches from an index first, then visit the table's pages in order |
| `actual time` · `rows` · `loops` | milliseconds to the first row and the last · rows per loop · how many times it ran |
| `Rows Removed by Filter` | rows read for nothing: the index didn't narrow them down |
| `Heap Fetches` | in an index-only scan, rows it still checked in the table, on pages changed since the last VACUUM |
| `Buffers: shared hit` · `read` | 8 KB pages found in Postgres's cache · pages it had to fetch: the real cost of a query |

With `loops=3`, multiply `rows` by 3: a parallel scan shows each worker's average.

### Designing an index

- **Equality first, then range, then order.** `account_id = ?`, then `created_at` between two dates, then `ORDER BY created_at, id`. The index on `(account_id, created_at, id)` jumps to one wallet at one date, and reads its rows already sorted.
- **`INCLUDE`, to cover.** Extra columns in the index's leaves, which can't be searched on but come back with each entry. With `direction` and `amount` there, sums never visit the table.
- **Partial, when only some rows matter.** `WHERE published_at IS NULL`: the outbox's index holds only events still to publish, so it stays tiny forever.
- **Every index has a price.** Disk, memory, and a little more work on every `INSERT`. `entries` has four now.
- **`CREATE INDEX CONCURRENTLY`.** Two passes over the table instead of a lock on it, so writes carry on. It's slower, and never runs inside a transaction: its migration file holds that one statement. If it fails, it leaves an `INVALID` index to drop before trying again.

### Indexes on entries

| Index | For |
| --- | --- |
| `entries_pkey` on `(id)` | each entry |
| `entries_transaction_id_idx` on `(transaction_id)` | a transaction's entries |
| `entries_account_id_id_idx` on `(account_id, id)` | an account's entries, in the order they were posted |
| `entries_account_id_created_at_idx` on `(account_id, created_at, id) INCLUDE (direction, amount)` | statements, and balances before a date |

### Statements, before and after

A statement asks for two things: the balance before its first day, and its entries a page of 500 at a time, keyed on `(created_at, id)`. With 2 years of history, a shop with 105,120 entries, asking for October:

| Query | Before: `(account_id, id)` | After: `(account_id, created_at, id)` |
| --- | --- | --- |
| Opening balance | Bitmap Heap Scan: all 105,120 entries, 12,775 removed by filter, 12,980 table pages · 27 ms | Index Only Scan: 92,345 entries, 0 heap fetches, 761 index pages · 19 ms |
| First page | Parallel Bitmap Heap Scan of all 105,120, then a sort of October's 4,464 · 13 ms | Index Scan: 500 rows in order, then the `LIMIT` stops it · 3.7 ms |

The page now costs the same for any month, however much history there is. The balance still adds up every earlier entry, only from far fewer pages; to stop it growing with history, it would start from a stored balance at a month's end.

```sh
# 2 years of deposits, every 2 minutes, a fifth of them to the wallet in $S
docker compose exec -T postgres psql -U payments -d wallet -v ON_ERROR_STOP=1 -v wallet=$S < loadtest/history.sql

# the statement's two query plans
docker compose exec -T postgres psql -U payments -d wallet -v wallet=$S < loadtest/statement.sql
```

## A pool for reports

A transfer holds a connection for a few milliseconds. A statement, a trial balance or a reconciliation holds one for as long as it reads: a trial balance over 2 years of history takes 0.2 s. In one pool, enough of them at once would take every connection, and transfers would queue behind month end.

So the wallet has two pools, against the same database:

| Pool | Size | Used by |
| --- | --- | --- |
| `main` | `WALLET_DB_MAX_CONNS` (10) | everything else |
| `reports` | `WALLET_DB_REPORT_CONNS` (2) | statements, trial balances, reconciliations |

`Store.ReportsOn` sets the second pool. Without it, as in tests, reports use the main one. A report waits for one of its own 2 connections, so reports queue among themselves, and never for a transfer's.

`loadtest/month-end.sh` pulls the trial balance eight at a time for a minute, while balance reads go through the gateway:

| | Idle | During month end |
| --- | --- | --- |
| balance read, p50 · p95 | 7.5 ms · 8.3 ms | 7.5 ms · 8.2 ms |
| `main` pool waits | | 0 |
| `reports` pool | | 590 trial balances, 588 waits, 359 s waited |

The eight finance clients queued for the 2 report connections, each pull waiting about 0.6 s, while transfers and balances never waited at all. More report connections would serve finance faster, at the price of more load on Postgres while they run.

```sh
sh loadtest/month-end.sh &
curl -s localhost:8081/metrics | grep -E '^db_pool_(acquired_conns|waits_total)'
```

## Profiling

Metrics say a service is slow; a profile says where. Go's profiler, `net/http/pprof`, samples a running service: which functions use the CPU, which allocate, what every goroutine is waiting on. The gateway, wallet and transfer serve it from `internal/platform/debug`.

| Service | Port | Profiler |
| --- | --- | --- |
| gateway | 9088 | `https://gateway:9088/internal/debug/pprof/` |
| wallet | 9091 | `https://wallet:9091/internal/debug/pprof/` |
| transfer | 9083 | `https://transfer:9083/internal/debug/pprof/` |

Each service serves its own, on its internal port, over mTLS, for the `ops` certificate only (`mtls.Allow("ops")`). The gateway never routes `/internal/` to the others: a profile shows code paths and can dump memory, so it's never public. Any other certificate gets 403, and so does the public port.

`debug.Handler` is mounted on our own muxes. Importing `net/http/pprof` also registers it on `http.DefaultServeMux`, which none of our servers use, and none ever should.

### Taking a profile

```sh
ops="--cacert secrets/tls/ops/ca.pem --cert secrets/tls/ops/cert.pem --key secrets/tls/ops/key.pem"

# 20 s of CPU: start load first, or it only sees the idle service
curl -s ${=ops} --connect-to ::localhost: -o /tmp/wallet.pprof \
  "https://wallet:9091/internal/debug/pprof/profile?seconds=20"

# every allocation since the service started
curl -s ${=ops} --connect-to ::localhost: -o /tmp/gateway-allocs.pprof \
  "https://gateway:9088/internal/debug/pprof/allocs"

# every goroutine, and what it's waiting on, as text
curl -s ${=ops} --connect-to ::localhost: \
  "https://transfer:9083/internal/debug/pprof/goroutine?debug=2"
```

`${=ops}` splits the flags in zsh; in bash, `$ops`. `--connect-to ::localhost:` asks for the name in the service's certificate while connecting to localhost.

| Profile | Shows |
| --- | --- |
| `profile?seconds=N` | CPU: where time goes, sampled 100 times a second |
| `allocs` | memory allocated, by where, since start: `alloc_space` bytes, `alloc_objects` count |
| `heap` | memory still in use, by where it was allocated |
| `goroutine` | every goroutine's stack: leaks and stuck calls |
| `mutex` · `block` | waiting on locks and channels; empty unless the rates are turned on |
| `trace?seconds=N` | every scheduling event, for `go tool trace` |

### Reading one

```sh
go tool pprof -top -nodecount=10 /tmp/wallet.pprof
go tool pprof -top -cum -show 'payments/internal/wallet\.' /tmp/wallet.pprof
go tool pprof -sample_index=alloc_space -top /tmp/gateway-allocs.pprof

# flame graph and source, in the browser, while it runs
go tool pprof -no_browser -http localhost:8090 /tmp/gateway-allocs.pprof
```

- `flat` is time in the function itself, `cum` with everything it calls. `-cum` sorts by it, so callers like a handler come first.
- `Total samples = 40ms (0.2%)` over 20 s means the service was idle. A profile only shows the load it saw.
- A CPU profile has only `samples` and `cpu`; `alloc_space` needs the `allocs` profile.
- `-show` keeps only matching functions. With no load, ours never ran, so nothing matches.

## Benchmarks

A profile finds a cost; a benchmark proves a fix. The gateway's proxy allocated a 32 KB copy buffer for every response, at the top of its `allocs` profile. `BufferPool` in `internal/gateway/proxy.go` reuses them from a `sync.Pool`:

```sh
go test -short -run '^$' -bench Proxy -benchmem -count 10 ./internal/gateway > /tmp/new.txt
go tool benchstat /tmp/old.txt /tmp/new.txt
```

| | Before | After | |
| --- | --- | --- | --- |
| time per request | 46.24 µs | 41.90 µs | −9.39% |
| memory per request | 48.10 KiB | 16.66 KiB | −65.36% |
| allocations per request | 128 | 127 | |

Run each side 10 times: benchstat reports the change only when it's bigger than the noise, with its p-value.
