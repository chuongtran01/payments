# Webhooks

Users register a URL; their servers are told when their transfers finish.

```mermaid
flowchart LR
    T[transfer] -- outbox --> N[(Kafka)]
    N --> F[FanOut]
    F -- one row per endpoint --> D[(webhook_deliveries)]
    D -- ClaimDue --> W[Worker]
    W -- signed POST --> U[user's server]
    W -- RecordAttempt --> D
```

- **FanOut** reads `transfer.events`, as consumer group `webhook-fanout`, and
  inserts a delivery for each of the user's endpoints that wants the event type.
  No HTTP here, so a slow receiver never holds up a partition.
  `UNIQUE (endpoint_id, event_id)` absorbs events read again. Only events after an endpoint exists are delivered.
- **The table is the queue** and the delivery log.
- **Workers** claim up to 20 `pending`, due rows with `FOR UPDATE SKIP LOCKED`,
  pushing `next_attempt_at` a minute ahead: a lease. A worker that dies only
  delays its rows until the lease runs out.

## Lifecycle

```mermaid
stateDiagram-v2
    direction LR
    [*] --> pending
    pending --> succeeded : 2xx
    pending --> pending : failure, retries left
    pending --> failed : no retries left
    failed --> pending : replay
    succeeded --> pending : replay
```

After a failure, the next attempt waits 5 s, 5 min, 30 min, 2 h, 5 h, 10 h, 10 h
(+ up to 10% jitter); the 8th failure is final. `WEBHOOK_RETRY_SCHEDULE`
(e.g. `5s,10s,20s,40s`) overrides it. Replay resets a delivery to `pending`,
zero attempts, due now.

## What a receiver gets

```http
POST /their/path
Content-Type: application/json
Webhook-Id: <event id>
Webhook-Timestamp: <unix seconds>
Webhook-Signature: v1,<base64 HMAC-SHA256>

{"id": "…", "type": "transfer.completed.v1", "created_at": "…", "data": {transfer}}
```

Event types: `transfer.completed.v1`, `transfer.failed.v1`. Any 2xx within 10 s
is a success.

To verify ([Standard Webhooks](https://www.standardwebhooks.com/)):

1. Reject timestamps more than 5 minutes off.
2. Key = base64-decoded secret, without its `whsec_` prefix.
3. Compute `v1,` + `base64(HMAC-SHA256(key, "<id>.<timestamp>.<raw body>"))`.
4. Accept if it equals any of the space-separated signatures, in constant time.

Delivery is at least once and unordered: dedupe on `Webhook-Id`.

## API

| Route | |
|---|---|
| `POST /v1/webhooks/endpoints` | `{"url", "event_types"}`; returns the `secret`, once |
| `GET /v1/webhooks/endpoints` | without secrets |
| `DELETE /v1/webhooks/endpoints/{id}` | and its deliveries |
| `GET /v1/webhooks/deliveries?endpoint={id}` | latest 50 |
| `POST /v1/webhooks/deliveries/{id}/replay` | `202` |

Everything is scoped to the caller. Requests: [api/webhooks.http](../api/webhooks.http).

## SSRF

Users pick the URL, so the service refuses internal addresses: when an endpoint
is registered, and again on every connection, after DNS. Link-local (the cloud
metadata service at 169.254.169.254), unspecified and multicast are always
refused; loopback and private ones only in production, which also requires
`https`. Redirects aren't followed.

## Not done yet

Secret rotation, encrypting secrets at rest, deleting old deliveries, disabling
endpoints that keep failing.
