# Replace NATS JetStream with Kafka

**Done** (2026-12-31): every service publishes to and reads from Kafka, and NATS is gone, from the code, the dependencies, Compose, kind and the docs. What follows is the plan as it was carried out, with notes on each step. Since then, notification's retry topic is built too ([notification-retry.md](notification-retry.md)). Still open: a migration that drops the outbox's unused `subject` column.

## Summary

Events move from NATS JetStream to Kafka, and the transactional outbox stays as it is: the wallet and transfer services still write each event in the same transaction as the change, and the relay still publishes it afterwards. What changes is the broker under the relay and the three consumers (notification, webhook fan-out, eventlog).

Most of the move is a one-to-one swap: streams become topics, durable consumers become consumer groups, acks become committed offsets. The real work is retries: Kafka can't redeliver one message later, or skip it for good, so the notification and webhook consumers need retry topics and their own dead-letter step.

## Mapping

| Today (JetStream) | With Kafka | Notes |
|---|---|---|
| Streams `WALLET`, `TRANSFER` | Topics `wallet.events`, `transfer.events` | `retention.ms` of 30 days, as today's `MaxAge` |
| Subjects like `wallet.events.transfer.completed.v1` | Header `event-type` | Each message keyed by wallet or transfer ID, so one wallet's events stay in order within a partition |
| Durable consumers `notification`, `webhook-fanout`, `eventlog` | Consumer groups with the same names | Replicas of a service share a group's partitions |
| `FilterSubjects` | A check on `event-type` in code | Kafka delivers the whole topic; a consumer skips what it doesn't want |
| Ack | Commit the offset | Only after the message is handled, so a crash replays it |
| Nak, NakWithDelay, MaxDeliver, Term | Retry topics and a dead-letter step | The biggest change: next section |
| `Nats-Msg-Id` dedupe for 10 minutes | Header `event-id`, idempotent producer | The producer drops its own retries only; consumers are already idempotent, so repeats stay harmless |
| Trace context in NATS headers | Trace context in Kafka headers | A new header carrier for OpenTelemetry |

## Retries and dead letters

Retries move from the broker into our code. JetStream redelivers one message later (NakWithDelay), counts attempts (MaxDeliver) and drops one for good (Term). Kafka has none of these: a consumer reads a partition in order, and commits one offset that covers everything before it, so it can't skip ahead past a message it's still retrying.

The notification consumer handles a failure in three steps (the webhook fan-out needs only the first: see below):

1. **Retry in place**, a few times with a short backoff, for brief outages such as a database blip. The partition waits meanwhile.
2. **Hand it to a retry topic** (`notification.retry`) with the attempt count in a header, and commit. A retry consumer reads that topic, waits until the message is due, and handles it again. The main partition moves on.
3. **Dead letter** after the last attempt: write the row as today (`dead_letters` in the notification database), and commit. `make dead-letters` and `make replay-dead-letters` keep working.

```mermaid
flowchart LR
    topic[Topic partition] --> handle[Handle message]
    handle -- ok --> commit[Commit offset]
    handle -- fails --> inplace[Retry in place<br/>a few times, backoff]
    inplace -- still fails --> retrytopic[Retry topic<br/>commit, move on]
    retrytopic --> retryconsumer[Retry consumer<br/>handles it when due]
    retryconsumer -- ok --> commit
    retryconsumer -- last attempt fails --> dead[Dead letter row<br/>then commit]
```

Only the first retries hold up the partition; once a message is on the retry topic, the main consumer commits and moves on.

A message that can never succeed, such as one that isn't valid JSON (today's Term), skips steps 1 and 2 and goes straight to the dead letter.

**Open question:** one retry topic with a fixed delay, or a few with growing delays (for example 30 s, 5 min, 1 h). The second matches today's backoff more closely, at the cost of more topics.

## Code

The client is `twmb/franz-go`: pure Go, with consumer groups, an idempotent producer and an admin API in one library.

- **`internal/platform/kafkax`** (new, replaces `natsx`): connect, create topics if missing, wait for a topic, a header carrier for OpenTelemetry, a health check for `/readyz`.
- **Outbox relay** (`internal/platform/outbox/relay.go`) — done: it published every event to both NATS and Kafka while the consumers moved over, and now publishes to Kafka only, marking a row published once the broker has it. The outbox's `subject` column is no longer written: it has a default, so a version that still writes it can run beside one that doesn't during a rolling update, and a later migration drops it. Each service's outbox feeds one topic (`wallet.events`, `transfer.events`). The record's key is the event envelope's `aggregate_id` (the wallet, or the transfer), its headers `event-id`, `event-type` and the trace context. `ProduceSync` waits for the broker's ack, each send bounded by `PublishTimeout` (10 s), so a Kafka outage can't hold the batch's transaction open. A repeat after a crash is dropped by NATS but kept by Kafka: consumers skip an `event-id` they've seen.
- **Consumers**: rewrite `internal/notification/consume.go`, `internal/webhook/fanout.go` and `cmd/eventlog` on a consumer group loop, with the retry steps above. The handlers that do the work stay as they are.
    - `cmd/eventlog` — done: group `eventlog` on `wallet.events`, starting at the first record when it has no offset, committing after each batch is printed. Two things to carry over to the others:
        - With `BlockRebalanceOnPoll`, call `AllowRebalance` before `Close`: leaving the group is a rebalance, and `Close` would wait for it forever.
        - A member that's killed, not closed, stays in the group until its session times out (45 s), and every rebalance waits for it meanwhile. Shut consumers down cleanly.
    - Webhook fan-out — done: group `webhook-fanout` on `transfer.events`, starting at the end like NATS's `DeliverNew`. The service no longer connects to NATS. It skips the retry topic: its only failure is the database, which fails every event alike, so it retries in place for as long as it takes. The batch stops at the failed event, commits what came before, rewinds the partition to it (`SetOffsets`) and allows rebalances between tries, so the group isn't held up.
    - Notification — done: group `notification` on `transfer.events` and `wallet.events`, starting at the end. Kafka can't filter by event type, so it reads every wallet event and skips those it sends no email for. No retry topic yet: a failing event is retried in place with a growing backoff (1 s doubling, up to a minute), counted per record; after `MaxAttempts` (5), or at once on a permanent error, it's a dead letter and committed. Dead letters are keyed by topic, partition and offset (migration 2). The retry topic stays the next step: today one event that keeps failing holds up its partition for its 5 attempts.
- **Event packages** (`walletevents`, `transferevents`): a topic name and a message key instead of subjects and a `StreamConfig`.
- **Chaos tool** (`cmd/chaos/status.go`): consumer lag from the admin API instead of JetStream consumer info.
- **Config**: each service's `*_NATS_URL` becomes `*_KAFKA_BROKERS`.

## Infrastructure

One Kafka broker in KRaft mode replaces the NATS server everywhere it runs; KRaft needs no ZooKeeper.

- **Compose** (`docker-compose.yml`) — done, next to NATS: `apache/kafka:4.2.0`, healthy once the broker answers a client. Containers reach it at `kafka:9092`, the host at `localhost:9092`. Topics aren't created automatically: our code creates them. Once the services use it, they wait for it to be healthy, and `nats` goes.
- **kind** (`deploy/kind/infra.yaml`) — done, next to NATS: a one-broker StatefulSet and Service at `kafka:9092`, and `kafka` in the NetworkPolicy. `nats` goes once the services use it.
- **Helm** (`values.yaml`): the brokers' address in each service's environment.
- **Tests**: testcontainers' Kafka module in `internal/platform/testkit`, in place of the NATS module.
- **Game day** (`chaos/gameday.sh`): stop and start `kafka` instead of `nats`.

## Docs

`docs/events.md` is rewritten for Kafka: topics and keys, consumer groups and offsets, the retry topics and dead letters. These get smaller updates, wherever they name NATS or JetStream:

- `README.md`: the outbox highlight, the stack and the Compose line
- `docs/kubernetes.md`: the infrastructure and the NetworkPolicy
- `docs/chaos.md`: the broker outage in the game day
- `docs/testing.md`, `docs/observability.md`, `docs/webhooks.md`

## Order of work

Each step leaves the system working, so it can be committed and tested on its own.

1. `kafkax` and the outbox relay, with the relay's tests on a Kafka container. — done
2. The consumers, with retry topics and dead letters, and their tests.
3. Compose, so the whole stack runs on Kafka; the load test passes.
4. kind and Helm.
5. The chaos tool, the game day and the docs.

The last check is a game day with the broker stopped and started mid-run: every transfer settled, every cent where it should be, every notification and webhook delivered once.
