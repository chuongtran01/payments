# Notification retry topic

A failing notification is tried 3 times in place, then moves to a topic of its own for its later tries, so the rest of its partition goes on.

## The problem

The notification consumer reads a partition in order, and commits one offset that covers everything before it. So an event it's still retrying holds up its partition. Before the retry topic, that was up to 5 attempts, about 8 to 15 seconds with the default backoff, during which nobody behind it got an email.

That's fine when the failure is shared, the mail server or the database down: nothing behind it would work either. It isn't when the failure is one event's: one user the auth service can't find for a moment, one recipient's server answering "try again later", one event `compose` trips over. Then one event holds up everyone else's, and a run of them, for minutes.

## The design

```mermaid
flowchart LR
    main[transfer.events<br/>wallet.events] --> c[main consumer]
    c -- ok --> commit[commit]
    c -- "fails 3 tries in place" --> retry[(notification.retry)]
    retry --> r[retry consumer<br/>waits until due]
    r -- ok --> commit
    r -- "fails, attempts left" --> retry
    r -- last attempt fails --> dead[dead_letters]
    dead --> commit
```

**The main consumer** (group `notification`):

1. Handles the event. A failure that isn't permanent is retried in place twice, quickly (1 s, then 2 s), for brief blips like a database failover.
2. If it still fails, it produces a copy to `notification.retry`, then commits the original and goes on. The partition is no longer held up.
3. A permanent error goes straight to the dead letters.

**The retry consumer** (group `notification-retry`, in the same service):

1. Reads a record, and waits until it's due.
2. Handles it again. Done: commit.
3. Failed, with attempts left: produce it back to `notification.retry`, one attempt more and due later, then commit.
4. Failed on the last attempt, or permanently: write the dead letter, then commit.

**A retry record** is the original event, as it was: same key, same value, same `event-id`, `event-type` and trace headers. Plus:

| Header | For |
| --- | --- |
| `attempt` | how many times it has failed so far |
| `due-at` | when to try again, RFC 3339 |
| `error` | why it last failed, for the logs and the dead letter |
| `origin` | where the event first was: `topic/partition/offset` |

## Rules

- **Produce before commit.** The copy must be on the retry topic before the original's offset is committed: a crash in between would otherwise lose the event. A crash after producing, before committing, handles the event twice, which notification already absorbs by `event_id`.
- **Waiting without stalling the group.** Kafka has no delayed delivery: the retry consumer waits for `due-at` itself. Every record gets the same delay, so the topic is in due order, and waiting for the first one is enough. It waits with its partition paused (`PauseFetchPartitions`), never holding a batch: a batch held for 30 seconds would hold up every rebalance of its group.
- **Order is given up.** Once an event is on the retry topic, events after it are handled first. For emails that's fine. For anything whose order matters, such as balance changes, a retry topic would be wrong.
- **A shared outage still waits.** If the mail server is down for everyone, events move to the retry topic one after another, and fail there too. Nothing is lost: they're retried on their schedule, then kept as dead letters for `make replay-dead-letters`.

## Choices

| | One topic, one delay | A topic per delay |
| --- | --- | --- |
| Topics | `notification.retry` | `notification.retry.30s`, `.5m`, `.1h` |
| Waits | 30 s before each attempt | longer each time |
| Survives an outage of | about 2 minutes, then dead letters | over an hour |
| To run | one topic, one group | three of each |

One topic can't have growing delays: a record due in an hour would hold up one due in 30 seconds behind it. That's why tiered designs use one topic per delay.

**Chosen: one topic, 30 s, 4 more attempts** after the main consumer's 3. Longer outages end as dead letters, and replay handles them.

## Where it is

- **The topic**: `notification.retry`, 3 partitions, 7 days' retention, created by the notification service at start-up (`RetryTopicConfig`, in `internal/notification/retry.go`). It's the service's own, so it makes it.
- **The main consumer**: `Consume`, in `consume.go`. After `MaxAttempts` (3) tries in place, `sendToRetry` puts the event on the retry topic.
- **The retry consumer**: `ConsumeRetries`, in `retry.go`, on a client and group of its own. The `Notifier`'s `RetryTopic`, `RetryDelay` (30 s) and `RetryAttempts` (4) set it up. If even sending an event back, or keeping its dead letter, fails, its partition waits 5 seconds and tries again.
- **Dead letters**: from the retry topic, so their topic, partition and offset are the retry record's. The `origin` header says where the event first was, and goes in the dead letter's error.
- **`cmd/chaos`**: the `notification-retry` group is in the backlog check, so a game day waits for retries to finish.
- **Tests** (`notifier_test.go`, `retry_test.go`): a failing event goes to the retry topic with its headers; it doesn't hold up the next one in its partition; it's tried no sooner than it's due, and again until it works; after the last attempt, or a permanent error, it's a dead letter naming its origin. A crash between producing and committing isn't tested as such: it handles the event twice, and `TestNotifyOnce` shows the second time sends nothing.
