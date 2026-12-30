# Events

When something happens to money, other services hear about it through NATS JetStream: notification emails the user, webhook tells the user's servers. An event must go out if and only if its change was committed, however a process crashes.

```mermaid
flowchart LR
    subgraph svc["wallet or transfer"]
        tx["one transaction:<br/>the change + an outbox row"]
        relay["relay"]
    end
    js[("JetStream<br/>WALLET, TRANSFER")]
    n["notification"]
    w["webhook fan-out"]
    tx -- "NOTIFY at commit" --> relay
    relay -- "publish, Nats-Msg-Id" --> js
    js --> n
    js --> w
```

## Why an outbox

A commit and a publish are two systems, and nothing makes them succeed together:

| Instead | Goes wrong when | Then |
| --- | --- | --- |
| commit, then publish | the process dies, or NATS is down, in between | the money moved, and nobody hears |
| publish, then commit | the commit fails | everybody hears about something that didn't happen |

So the event is a row, written in the same transaction as the change (`InsertOutboxEvent`, in `internal/wallet/events.go` and `internal/transfer/store.go`). Both commit, or neither. Publishing is a separate job, which can be retried until it works.

## The outbox table

Each service with events has its own, in its own database (wallet's `000004_outbox`, transfer's `000002_outbox`; `trace_context` came later):

| Column | For |
| --- | --- |
| `seq` | the order events were written, and are published |
| `event_id` | the event's ID, sent as its `Nats-Msg-Id` |
| `subject`, `payload` | where it goes, and what it says: `json`, not `jsonb`, so the bytes stay as written |
| `trace_context` | so the trace continues through NATS |
| `published_at` | `NULL` until the relay has published it |

A partial index on `seq WHERE published_at IS NULL` holds only what's left to publish, so it stays tiny.

## The relay

`internal/platform/outbox/relay.go`, in the wallet and in transfer:

```
BEGIN
  SELECT ... WHERE published_at IS NULL ORDER BY seq LIMIT 100 FOR UPDATE SKIP LOCKED
  publish each, in order, until one fails
  UPDATE outbox SET published_at = now() WHERE seq = ANY(<those that made it>)
COMMIT
```

- **`FOR UPDATE SKIP LOCKED`**: each replica's relay locks its batch, and others pass over it, so they share the work without publishing the same rows at once.
- **Published means stored**: JetStream acknowledges a publish once the stream has stored it. A consumer's ack has nothing to do with it.
- **When to look**: a trigger sends `NOTIFY outbox` when a transaction that wrote events commits (never after a rollback), and the relay, which `LISTEN`s, goes at once. Otherwise it polls, waiting from 50 ms up to 5 s, so it still works if the listening connection drops. After a full batch, it goes again straight away.

## At least once

The relay can publish and then die before marking the row: it publishes it again. So events arrive **at least once**, never exactly once, and duplicates are handled twice over:

1. **JetStream drops repeats**: the relay sends the event's ID as `Nats-Msg-Id`, and a stream ignores an ID it saw in the last 10 minutes (`Duplicates`).
2. **Consumers are idempotent**, for everything else, like a message delivered again after a lost ack:

| Consumer | A repeat finds |
| --- | --- |
| notification | its `notifications` row, by `event_id`: skipped. The row is written and the email sent in one transaction, so a failed send leaves no row, and is retried |
| webhook fan-out | its deliveries, by `(endpoint_id, event_id)`: nothing written |

A notification can still go out twice: sent, then the commit fails. For an email that's acceptable; for money it wouldn't be, which is why money never moves on an event.

## Streams

| Stream | Subjects | Published by |
| --- | --- | --- |
| `WALLET` | `wallet.events.wallet.created.v1`, `.deposit.completed.v1`, `.transfer.completed.v1`, `.conversion.completed.v1` | the wallet |
| `TRANSFER` | `transfer.events.completed.v1`, `.failed.v1`, `.review_required.v1` | transfer |

Both keep events for 30 days, read or not, so a new consumer can replay history and a fixed one can catch up. The publisher creates its stream at start-up (`natsx.EnsureStream`); consumers wait for it (`natsx.WaitForStream`), since in Kubernetes nothing starts in order.

Every event is an envelope, `internal/platform/events`: `id`, `type` (versioned: `.v1`), `aggregate_id`, `occurred_at`, and `data`. A new version is a new type, published beside the old one, until nobody reads the old.

## Consumers

| Consumer | Reads | Does |
| --- | --- | --- |
| notification | `transfer.events.>`, `wallet.events.transfer.completed.v1` | emails the user |
| webhook | `transfer.events.>` | writes a delivery per endpoint, for its workers |

Each is a **durable** consumer: JetStream remembers how far it got, across restarts and replicas. Messages are acked explicitly, and anything not acked within `AckWait` (30 s) comes again.

| Outcome | notification | webhook |
| --- | --- | --- |
| done | `Ack` | `Ack` |
| can't be read | dead letter, `Term` | `Term`: dropped, logged |
| failed, might work later | `NakWithDelay`, backing off | `NakWithDelay(5s)` |
| failed `MaxDeliver` times | dead letter, `Term` | retried until it works |

Dead letters go to notification's `dead_letters` table, and `notification_dead_letters_total` counts them: it should stay at zero. `make dead-letters` lists them, and `make replay-dead-letters` tries them again.

## Watching it

- `outbox_pending_events` and `outbox_lag_seconds`: how many wait to be published, and how old the oldest is. Lag that grows means the relay or NATS is stuck.
- The trace of a request continues through the outbox and NATS into the consumer: see [observability.md](observability.md).
- The chaos game day stops NATS for 30 s: events pile up in the outboxes, then drain, and it checks that every one arrived. See [chaos.md](chaos.md).
