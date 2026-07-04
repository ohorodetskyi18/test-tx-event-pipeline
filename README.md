# Async Event Processing Service

A small asynchronous transaction-event pipeline in Python.

`POST /events` → **RabbitMQ** → consumer (dedup → convert to USD → store) → **PostgreSQL**,
with retry/backoff via a RabbitMQ dead-letter (DLX) topology, read APIs, and Prometheus metrics.

```
Producer (FastAPI)  ──▶  RabbitMQ (events.main)  ──▶  Consumer  ──▶  PostgreSQL
                              ▲                          │
                              └── retry (5s/15s/60s/300s) ┘ ── DLQ (after 4 retries)
```

---

## Architecture decisions

| Decision | Choice | Why |
|---|---|---|
| Queue | **RabbitMQ** | Classic, well-understood message-queue with a built-in DLX mechanism for retries |
| Delivery semantics | **At-least-once** + idempotent processing | Exactly-once is impractical in distributed systems without a transactional outbox; idempotency at the DB level is simpler and more robust |
| Dedup | **`PRIMARY KEY(id)`** + insert-then-ignore-conflict | Dedup "for free" at the DB level, no separate idempotency store |
| Database | **PostgreSQL** | Simple `SUM`/`COUNT` aggregation for the summary, reliable, standard |
| Retry/backoff | **Multi-stage exponential backoff** via RabbitMQ DLX (5s → 15s → 60s → 5m) | Demonstrates reliability patterns without custom scheduler code |
| DLQ | Dedicated `events.dlq` after 4 retry rounds | Explicit place to inspect "poison" events |
| Currency lookup | Module with in-memory cache + stale fallback | A flaky external rate API must not block processing; `fx_rate` and `fx_rate_is_stale` are stored for audit |
| RabbitMQ client | **`pika`** (blocking) with publisher confirms | Simpler for a standalone worker; confirms on both API publish and consumer retry/DLQ publish |
| Shared kernel | **`shared/`** package (config + DB models) | Keeps API and consumer decoupled from each other's HTTP/worker code |

---

## How to run

Requirements: Docker + Docker Compose.

```bash
cp .env.example .env
docker compose up --build
```

This starts four services: `rabbitmq`, `postgres`, `api`, `consumer`.

- API: <http://localhost:8000> (docs at <http://localhost:8000/docs>)
- RabbitMQ Management UI: <http://localhost:15672> (login `events` / `events`)
- Consumer metrics: <http://localhost:8001/metrics>

### Try it

Send an event:

```bash
curl -X POST http://localhost:8000/events \
  -H "Content-Type: application/json" \
  -d '{
        "id": "11111111-1111-1111-1111-111111111111",
        "user_id": "user-1",
        "amount": 100.50,
        "currency": "EUR",
        "timestamp": "2026-01-01T12:00:00Z"
      }'
```

Get the user summary (total USD + transaction count):

```bash
curl http://localhost:8000/users/user-1/summary
```

Get paginated transactions (optional `from`/`to` ISO timestamps):

```bash
curl "http://localhost:8000/users/user-1/transactions?page=1&page_size=50"
curl "http://localhost:8000/users/user-1/transactions?from=2026-01-01T00:00:00Z&to=2026-02-01T00:00:00Z"
```

Check health (verifies PostgreSQL **and** RabbitMQ):

```bash
curl http://localhost:8000/health
```

### API

| Method | Path | Description |
|---|---|---|
| `POST` | `/events` | Validate and enqueue an event → `202 Accepted` |
| `GET` | `/users/{user_id}/summary` | `{user_id, total_usd, transaction_count}` |
| `GET` | `/users/{user_id}/transactions?from=&to=&page=&page_size=` | Paginated list (includes `fx_rate`, `fx_rate_is_stale`) |
| `GET` | `/metrics` | Prometheus metrics (API side) |
| `GET` | `/health` | Readiness probe (DB + RabbitMQ) |

---

## Why RabbitMQ

RabbitMQ is the classic choice for a message-queue task: it is easy to reason about,
ships with a management UI, and — most importantly here — has a built-in dead-letter
exchange (DLX) mechanism. That lets us implement staged exponential backoff purely
through queue configuration (`x-message-ttl` + `x-dead-letter-exchange`) without writing
a custom scheduler. The whole topology is declared once in `rabbitmq/definitions.json`
and loaded on startup.

## At-least-once vs exactly-once

This service is **at-least-once with idempotent processing**.

Exactly-once delivery across a broker + database is not practically achievable without a
transactional outbox / two-phase commit, which is overkill here. Instead, the consumer only
`ack`s a message after it is safely stored **or** safely re-published to a retry/DLQ queue.
If re-publish fails, the message is **`nack(requeue=True)`** so it is not lost. Because a
message may be delivered more than once, the store step is **idempotent**: inserts rely on
`PRIMARY KEY(id)` and duplicates are ignored. Conflicting payloads for the same `id` are logged.

## Retry topology

On a transient failure the consumer reads `x-retry-count` from the message headers and
re-publishes the event to the next wait queue (with publisher confirms), then `ack`s the original:

`events.retry.5s → events.retry.15s → events.retry.60s → events.retry.300s`

Each `events.wait.Ns` queue has no consumer — only a TTL and a dead-letter back to
`events.direct`, so the message re-enters `events.main` after the delay. With
`MAX_RETRIES=4`, a message gets **one initial attempt plus four delayed retries** before
landing in `events.dlq`. Malformed or permanently invalid events (bad JSON, unknown currency)
skip retries and go straight to the DLQ.

## Trade-off I made

Retry-stage routing is done **in the consumer code** (read `x-retry-count`, pick the target
exchange) rather than fully declaratively in RabbitMQ. This is a slightly less "pure" DLX
pattern, but it gives precise control over the exponential-backoff schedule and per-stage
metrics without extra plugins.

## What I'd change at 10x load

- **Kafka** instead of RabbitMQ for partitioning, replay, and higher throughput.
- Multiple consumer instances + `prefetch` tuning for horizontal scaling.
- **Batch inserts** into the DB instead of one insert per event.
- **Keyset pagination** instead of `LIMIT/OFFSET` for `/transactions`.
- A **circuit breaker** around the rate-lookup service.
- A dedicated **read replica** for `summary` / `transactions` queries.

---

## Metrics

Consumer metrics (Prometheus, on `:8001/metrics`):

- `events_stored_total` — new rows inserted
- `events_deduped_total` — duplicate `id`s ignored
- `events_failed_total{reason="permanent|exhausted"}` — routed to DLQ
- `events_retried_total{stage="5s|15s|60s|300s"}` — retries per stage
- `queue_depth` — messages ready in `events.main` (polled via the management API)

API metrics (on `:8000/metrics`): `events_received_total`, `events_publish_failures_total`.

---

## Tests

```bash
pip install -r requirements.txt
pytest -q

# or inside Docker without a local Python:
docker run --rm -v "${PWD}:/app" -w /app python:3.12-slim \
  sh -c "pip install -q -r requirements.txt && pytest -q"
```

- `tests/test_dedup.py` — duplicate `id` handling
- `tests/test_currency.py` — conversion, stale fallback, error paths
- `tests/test_retry.py` — retry/DLQ routing and publish failure propagation
- `tests/test_worker_ack.py` — ack only after success; nack on failed re-publish

---

## Project layout

```
.
├── docker-compose.yml
├── Dockerfile.api / Dockerfile.consumer
├── requirements.txt
├── .env.example
├── shared/                     # config + SQLAlchemy models (shared kernel)
├── rabbitmq/definitions.json   # exchanges/queues/bindings/TTL/DLX + events user
├── rabbitmq/rabbitmq.conf
├── db/init.sql                 # events schema + fx audit columns + index
├── api/                        # FastAPI routes, Pydantic models, publisher
├── consumer/                   # worker, retry routing, currency, metrics
└── tests/
```
