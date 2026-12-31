# Observability

Three signals, each answering its own question:

| Signal | Answers | Where it goes | Look at it in |
| --- | --- | --- | --- |
| Metrics | how much, how fast, how often: is something wrong? | Prometheus scrapes `/metrics` | Grafana, http://localhost:3000 |
| Traces | where one request spent its time, across every service | OTLP to Jaeger | Jaeger, http://localhost:16686 |
| Logs | what happened, in words, with the trace it belongs to | stdout, as JSON | `docker compose logs` |

A trace ID ties them together: every log line written inside a request carries it, and Jaeger finds the trace by it.

## Traces: OpenTelemetry and Jaeger

`telemetry.Setup` sends spans to the collector in `OTEL_EXPORTER_OTLP_ENDPOINT`, the standard variable. In Compose it's `http://jaeger:4318`, OTLP over HTTP; without it, tracing is off, and tests need no collector.

- **What a span says about its service:** name, version and environment, listed by hand, so only what we choose goes into a trace.
- **Sampling:** every trace in development, one in ten in production. The decision is made once, where a trace starts; everyone downstream follows their parent, so a trace is kept whole or not at all.
- **Batching:** spans leave in the background, a batch at a time. On shutdown, the service flushes the last batch, after everything else has stopped.

### Where spans come from

| Hop | Instrumented by | Span |
| --- | --- | --- |
| HTTP in | `httpx.Observe`, with `otelhttp` | one per request; `/healthz`, `/readyz` and `/metrics` are left out |
| HTTP out | `otelhttp.NewTransport` | one per call; the gateway's proxy, notification calling auth |
| gRPC | `otelgrpc` stats handlers, client and server | one per call, gateway and transfer to wallet |
| Postgres | `postgres.queryTracer`, a pgx tracer | one per query inside a trace, named for the statement; the SQL but never its arguments |
| Outbox and Kafka | `outbox`, with `telemetry.Carry` and `Extract`, the context in the record's headers | `publish` (producer), then `process` (consumer) in the service that receives it |
| Saga | `transfer` | `saga`, a step of a transfer, with `transfer.id` |
| Fan-out and email | `notification`, `webhook` | `fan out`, `smtp send` |

The gateway is the public edge: it starts a new trace for every request, whatever `traceparent` a client sends. Inside, trace context travels in the W3C headers, `traceparent` and `tracestate`.

### Across the outbox and the saga

Some work happens after its request has answered. An event is written to the outbox in the request's transaction, and the relay publishes it later; a transfer's saga runs its steps in the background. `telemetry.Carry` keeps the request's trace context with the row, the outbox row or the transfer, and `telemetry.Extract` continues the trace from it. The relay puts it in the Kafka record's headers, and notification and webhook continue from those. So a transfer's trace runs from the HTTP request through the saga, the wallet, the outbox, NATS, and the email it ends in.

Polling, like the relay looking for rows, isn't part of any trace, so its queries record nothing.

## Metrics: Prometheus

Each service serves `/metrics` on its HTTP port, and the gateway on 9080. Prometheus scrapes them every 5 seconds (`deploy/prometheus/prometheus.yml`): lively for a demo, where 15 to 30 seconds is more usual. Its targets are on `host.docker.internal`, so the services can run on the host or in Compose.

| Metric | Type | Labels | Says |
| --- | --- | --- | --- |
| `http_request_duration_seconds` | histogram | `method`, `route`, `code` | requests: their rate, errors and latency, from one metric |
| `db_pool_max_conns` · `db_pool_acquired_conns` | gauge | `pool` | connections allowed, and in use |
| `db_pool_acquires_total` · `db_pool_waits_total` · `db_pool_wait_seconds_total` | counter | `pool` | connections handed out, and how many and how long waited |
| `outbox_lag_seconds` · `outbox_pending_events` | gauge | | the oldest unpublished event's age, and how many wait |
| `transfers_finished_total` | counter | `state` | transfers completed, failed or reversed |
| `transfer_step_retries_total` | counter | `step` | saga steps that had to try again |
| `risk_decisions_total` | counter | `decision` | allow, review and deny |
| `notification_dead_letters_total` | counter | | events notification gave up on |
| `webhook_attempts_total` | counter | `status` | webhook deliveries tried, by how they went |
| `jobs_leader` · `job_runs_total` | gauge · counter | · `job`, `status` | whether this replica leads the scheduled jobs, and their runs |
| `reconciliation_discrepancies` | gauge | | what the last reconciliation found; anything but 0 is a bug |

`route` is the pattern that matched, like `/v1/wallets/{id}/balance`, never the path itself (`unmatched` when none did): a label per wallet ID would make a time series per wallet.

A gauge is read when Prometheus scrapes, like the pool's `Stat()`; a counter only goes up, and `rate()` or `increase()` turns it into a speed.

```promql
sum by (service) (rate(http_request_duration_seconds_count[1m]))                          # requests per second
histogram_quantile(0.99, sum by (le, route) (rate(http_request_duration_seconds_bucket[1m])))  # p99 latency
rate(db_pool_wait_seconds_total[1m]) / rate(db_pool_waits_total[1m])                       # average wait
```

## Dashboards: Grafana

Nothing in Grafana is clicked together by hand. Its data sources, Prometheus and Jaeger, come from `deploy/grafana/provisioning`, and the **Payments** dashboard from `deploy/grafana/dashboards/payments.json`, picked up within 10 seconds of a change. Login is off and everyone is an admin: development only.

| Panel | From |
| --- | --- |
| Requests per second, by service | `http_request_duration_seconds_count` |
| Server errors per second | the same, with `code=~"5.."` |
| p99 latency by route | `http_request_duration_seconds_bucket` |
| Transfers finished, last 5 minutes | `transfers_finished_total` |
| Saga step retries, last 5 minutes | `transfer_step_retries_total` |
| Outbox lag | `outbox_lag_seconds` |
| Dead letters | `notification_dead_letters_total` |
| Discrepancies | `reconciliation_discrepancies`; red from 1 |

To change a panel, edit it in Grafana, export the JSON, and save it over `payments.json`: the file is the source.

## Logs

`slog`, as JSON in Compose (`LOG_FORMAT=json`), like production. `logging.With` adds attributes to a context, like `request_id`, `user_id`, or the calling service's `peer`, and every line logged with that context carries them. Inside a trace, each line also gets `trace_id` and `span_id`:

```sh
docker compose logs --no-log-prefix wallet | jq -cR 'fromjson? | select(.trace_id == "4bf92f3577b34da6a3ce929d0e0e4736")'
```

Search the same ID in Jaeger to see the whole request, or in every service's logs to see what each one said about it.

## Following one request

1. Grafana shows p99 latency rising on a route, or errors.
2. Jaeger: search the service and operation, sorted by duration. The slowest trace shows which hop took the time: a query, a gRPC call, a wait in the outbox.
3. Its trace ID finds every log line of that request, in every service.
4. For a slow query, its plan; for a busy service, a profile: see [performance.md](performance.md).
