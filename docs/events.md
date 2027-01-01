# Events

When something happens to money, other services hear about it through Kafka: notification emails the user, webhook tells the user's servers. An event must go out if and only if its change was committed, however a process crashes.

```mermaid
flowchart LR
    subgraph svc["wallet or transfer"]
        tx["one transaction:<br/>the change + an outbox row"]
        relay["relay"]
    end
    kafka[("Kafka<br/>wallet.events, transfer.events")]
    n["notification"]
    w["webhook fan-out"]
    tx -- "NOTIFY at commit" --> relay
    relay -- "produce, acks=all" --> kafka
    kafka --> n
    kafka --> w
```

## Why an outbox

A commit and a publish are two systems, and nothing makes them succeed together:

| Instead | Goes wrong when | Then |
| --- | --- | --- |
| commit, then publish | the process dies, or Kafka is down, in between | the money moved, and nobody hears |
| publish, then commit | the commit fails | everybody hears about something that didn't happen |

So the event is a row, written in the same transaction as the change (`InsertOutboxEvent`, in `internal/wallet/events.go` and `internal/transfer/store.go`). Both commit, or neither. Publishing is a separate job, which can be retried until it works.

## The outbox table

Each service with events has its own, in its own database (wallet's `000004_outbox`, transfer's `000002_outbox`; `trace_context` came later):

| Column | For |
| --- | --- |
| `seq` | the order events were written, and are published |
| `event_id` | the event's ID, sent as its `event-id` header |
| `payload` | what it says: `json`, not `jsonb`, so the bytes stay as written |
| `trace_context` | so the trace continues through Kafka |
| `published_at` | `NULL` until the relay has published it |

`subject` is left over from NATS, unwritten: a later migration drops it. A partial index on `seq WHERE published_at IS NULL` holds only what's left to publish, so it stays tiny.

## The relay

`internal/platform/outbox/relay.go`, in the wallet and in transfer:

```
BEGIN
  SELECT ... WHERE published_at IS NULL ORDER BY seq LIMIT 100 FOR UPDATE SKIP LOCKED
  produce each, in order, until one fails
  UPDATE outbox SET published_at = now() WHERE seq = ANY(<those that made it>)
COMMIT
```

- **`FOR UPDATE SKIP LOCKED`**: each replica's relay locks its batch, and others pass over it, so they share the work without publishing the same rows at once.
- **Published means stored**: `ProduceSync` returns once every in-sync replica has the record (`acks=all`). Whether anyone has read it has nothing to do with it.
- **Never waits for ever**: a Kafka client retries a record for as long as no broker answers, so each send is bounded by `PublishTimeout` (10 s). Otherwise a Kafka outage would hold the batch's transaction, and its rows' locks, open.
- **When to look**: a trigger sends `NOTIFY outbox` when a transaction that wrote events commits (never after a rollback), and the relay, which `LISTEN`s, goes at once. Otherwise it polls, waiting from 50 ms up to 5 s, so it still works if the listening connection drops. After a full batch, it goes again straight away.

## Records

| Topic | Event types | Key | Published by |
| --- | --- | --- | --- |
| `wallet.events` | `wallet.wallet.created.v1`, `wallet.deposit.completed.v1`, `wallet.transfer.completed.v1`, `wallet.conversion.completed.v1` | the wallet, the sender's for a transfer or a conversion | the wallet |
| `transfer.events` | `transfer.completed.v1`, `transfer.failed.v1`, `transfer.review_required.v1` | the transfer | transfer |

- **The key is the envelope's `aggregate_id`.** Records with one key go to one partition, in order, so a wallet's events are read in the order they happened. Different keys spread over the 3 partitions, so consumers can share the work.
- **Headers**: `event-id`, `event-type`, and the trace context. Consumers can tell what a record is without decoding it.
- **Topics** keep records for 30 days, read or not, so a new consumer can replay history and a fixed one can catch up. The publisher creates its topic at start-up (`kafkax.EnsureTopic`); consumers wait for it (`kafkax.WaitForTopic`), since in Kubernetes nothing starts in order.

Every event is an envelope, `internal/platform/events`: `id`, `type` (versioned: `.v1`), `aggregate_id`, `occurred_at`, and `data`. A new version is a new type, published beside the old one, until nobody reads the old.

## At least once

The relay can publish and then die before marking the row: it publishes it again. A consumer can handle a record and die before committing it: it reads it again. So events arrive **at least once**, never exactly once, and every consumer is idempotent, by the event's ID:

| Consumer | A repeat finds |
| --- | --- |
| notification | its `notifications` row, by `event_id`: skipped. The row is written and the email sent in one transaction, so a failed send leaves no row, and is retried |
| webhook fan-out | its deliveries, by `(endpoint_id, event_id)`: nothing written |

A notification can still go out twice: sent, then the commit fails. For an email that's acceptable; for money it wouldn't be, which is why money never moves on an event.

## Consumers

| Consumer group | Reads | Does |
| --- | --- | --- |
| `notification` | `transfer.events`, `wallet.events` | emails the user. Kafka can't filter by type, so it skips wallet events it sends no email for |
| `notification-retry` | `notification.retry` | tries again the events notification failed, when they're due |
| `webhook-fanout` | `transfer.events` | writes a delivery per endpoint, for its workers |

A **consumer group** shares a topic's partitions between its members, one owner per partition, so the replicas of a service split the work. The brokers keep the group's **committed offset** in each partition: where to go on after a restart, or when a partition moves to another member. The groups start at the end of a topic the first time, with the next event, except the retry group: every record on its topic is an email still owed.

Each consumer's loop (`internal/notification/consume.go`, `internal/webhook/fanout.go`):

1. Poll a batch. Rebalances wait until the batch is done (`BlockRebalanceOnPoll`), so a partition never moves halfway through it.
2. Handle each record, partition by partition, in order. On the first failure, stop: nothing after it is handled.
3. Commit what was handled (`CommitRecords`), and rewind each partition to its first record not handled (`SetOffsets`), so the next poll reads it again.
4. Allow rebalances, and after a failure, wait before trying again.

An offset covers everything before it, so a consumer can't skip past a record it's still retrying: its partition waits.

| Outcome | notification | webhook |
| --- | --- | --- |
| done | committed | committed |
| can't be read, or failed for good | dead letter, committed | logged, committed |
| failed, might work later | retried in place, about 1 s, then 2 s | retried in place, every 5 s |
| failed `MaxAttempts` (3) times | on `notification.retry`, committed | retried until it works |
| failed there, attempts left | back on `notification.retry`, due 30 s later | |
| failed all 7 times | dead letter, committed | |

The fan-out's only failure is its database, which fails every event alike, so it retries until the database is back. Notification's failures can be one email's, so after 3 tries an event moves to the retry topic, and the rest of its partition goes on: see [notification-retry.md](notification-retry.md).

Dead letters go to notification's `dead_letters` table, keyed by topic, partition and offset (offsets count per partition; after retries, the retry record's, and the error names where the event first was), and `notification_dead_letters_total` counts them: it should stay at zero. `make dead-letters` lists them, and `make replay-dead-letters` tries them again.

## Watching it

- `outbox_pending_events` and `outbox_lag_seconds`: how many wait to be published, and how old the oldest is. Lag that grows means the relay is stuck, or Kafka is down.
- A consumer group's lag: how far its committed offsets are behind the end of each partition. `kafka-consumer-groups.sh --describe --group notification`, in the Kafka container, shows it.
- The trace of a request continues through the outbox and Kafka into the consumer: see [observability.md](observability.md).
- The chaos game day stops Kafka for 30 s: events pile up in the outboxes, then drain, and it checks that the consumer groups handled every one. See [chaos.md](chaos.md).
