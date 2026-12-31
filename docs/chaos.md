# Chaos

The load test asks whether the system is fast. A game day asks whether it's correct while things break: crashes, outages and a bad network, with transfers being sent the whole time. When it's over, every cent must be where it should be.

```sh
make chaos-up                                              # the whole system, with Toxiproxy in two places
go run ./cmd/chaos -duration 3m -faults chaos/gameday.sh   # the load, the faults, then the verdicts
```

## Toxiproxy

A TCP proxy whose links can be slowed or cut on demand, through its API on port 8474. `make chaos-up` routes two of our calls through it:

```
gateway ──→ toxiproxy:18083 ──→ transfer ──→ toxiproxy:19081 ──→ wallet (gRPC)
```

`deploy/chaos/toxiproxy.json` defines the two proxies: where each listens, and its **upstream**, the service it forwards to. With no faults added, it passes bytes through untouched. It works at the TCP level, so mTLS still holds end to end: transfer checks for the wallet's certificate whatever address it dials.

```sh
curl -s localhost:8474/proxies/wallet/toxics --json '{"name":"slow","type":"latency","attributes":{"latency":2500}}'
curl -s -X DELETE localhost:8474/proxies/wallet/toxics/slow
```

Without `make chaos-up`, `GATEWAY_TRANSFER_URL` and `TRANSFER_WALLET_ADDR` keep their direct addresses, and nothing goes through it.

## The run

`cmd/chaos`, in four phases:

1. **Sign up**: 20 customers with $50 each, and one wallet in euros.
2. **Load**: 20 transfers a second, between random customers, of $1 to $5. One in fifty goes to the euro wallet: held, refused, and refunded by the saga.
3. **Faults**: the `-faults` script runs alongside; each line it prints appears on the timeline, in yellow.
4. **Settle, then check**: wait (up to `-settle`, 3 minutes) until no saga is in flight and every event is delivered, then the verdicts.

Every five seconds it prints, from the databases, where things stand:

```
  5s  sent  100  retried    0 │ in flight   1  completed   98  failed   0  reversed  1 │ outbox   0
```

### Like a real client

Each transfer gets an `Idempotency-Key`, and is sent until the answer is final:

| Answer | Then |
| --- | --- |
| none: the 5 s timeout, or the connection broke | retry: it may or may not have happened |
| `5xx`, `429`, `request_in_progress` | retry |
| anything else | final |

Every retry uses the same key, so the server does it at most once: the client's half of exactly once. Retries wait a random time up to a limit that doubles, up to 5 s, so clients that failed together don't all come back together.

Register, log in and opening a wallet have no idempotency of their own, and don't need it: logging in changes nothing, and a second register or wallet is refused as a duplicate.

## The faults

`chaos/gameday.sh`, one after another, about two and a half minutes in all:

| Fault | For | Tests |
| --- | --- | --- |
| the wallet is killed | 15 s | sagas retry their steps until it's back |
| the transfer service is killed | 10 s | in-flight sagas resume from the database after it restarts |
| Kafka stops | 30 s | events wait in the outboxes, then go |
| 2.5 s latency to the wallet | 20 s | timeouts that may have worked: idempotent steps |
| the network to the wallet is cut | 15 s | calls that hang, not fail |
| Postgres restarts | | every service's pool reconnects |

## The verdicts

| Promise | Checks |
| --- | --- |
| every request made one transfer | each request's key matches exactly one transfer, with the ID the API answered; no extra transfers |
| no transfer stuck | every saga ended: `completed`, `failed` or `reversed` |
| the ledger agrees with every saga | a completed transfer's hold was captured to its receiver; a reversed one's released to its sender; a failed one held nothing; amounts match |
| every balance matches its transfers | each wallet holds its deposit plus and minus its completed transfers; the total is what was deposited |
| every event delivered | outboxes empty, and the notification and webhook consumer groups have handled every event since the game day began: in each partition, their committed offset is at the end |
| the reconciliation finds nothing | the wallet's own ledger checks, run once more after everything settled |

The first four compare two sources that could disagree: the API with the transfer database, the transfer database with the wallet's, balances with transfers. A fault that makes a step happen twice, or not at all, shows up as a mismatch.

Each prints ✓ or ✗ with its numbers, then a last line: "No money lost, made up, or moved twice", or "Something doesn't add up".

It exits 0 if every promise held, 1 if one didn't, 2 if it couldn't tell: a setup error, or a system that never settled.

`chaos/saga.sql` shows the transfer that needed the most tries, step by step: what each attempt did, and when.

```sh
docker compose exec -T postgres psql -U payments -d transfer < chaos/saga.sql
```
