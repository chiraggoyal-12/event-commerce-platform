# Event-Driven Commerce Platform

> **Work in progress.** This README is a skeleton that is filled in as each build stage lands.
> Sections marked _TODO_ are completed in the final documentation pass.

Four Spring Boot microservices (order, inventory, payment, notification) that cooperate **only via
Kafka events** to run an order saga with explicit compensation, at-least-once delivery made safe by
idempotent consumers, non-blocking retries and per-consumer dead-letter topics. Postgres is the
source of truth; Redis is a cache (idempotency fast path, stock lookups) that the system can lose
at any time without becoming incorrect. Micrometer, Prometheus and a provisioned Grafana dashboard
show request rates, P95/P99 latencies, saga latency and Kafka consumer lag, and a k6 load test
produces the numbers.

## Quick start

Only Docker is required on the host (Maven runs inside the image build).

```bash
docker compose up -d --build --wait   # or: make up
bash scripts/smoke-test.sh            # or: make smoke — happy path, out of stock, compensation,
                                      #     duplicate delivery, DLQ, stock cache, Redis outage,
                                      #     observability stack
bash scripts/load-test.sh             # or: make load-test — 40 orders/s for 3 min, prints P95/P99
```

Then open Grafana at http://localhost:3000: it lands directly on the provisioned dashboard.

The Makefile is a convenience wrapper; on Windows without `make`, run the commands above from Git Bash.

| Service | Port | Swagger UI |
|---|---|---|
| order-service | 8081 | http://localhost:8081/swagger-ui.html |
| inventory-service | 8082 | http://localhost:8082/swagger-ui.html |
| payment-service | 8083 | http://localhost:8083/swagger-ui.html |
| notification-service | 8084 | http://localhost:8084/swagger-ui.html |

Infrastructure: Kafka `localhost:9092`, Postgres `localhost:5432` (user/password `commerce`),
Redis `localhost:6379`. Observability: Grafana http://localhost:3000 (no login needed, `admin`/`admin`
to edit), Prometheus http://localhost:9090.

### Resource budget

Every container has a hard memory cap, so the whole stack is bounded at **5.7 GiB** and fits on a
16 GB laptop next to an IDE:

| Container | Memory cap | Notes |
|---|---|---|
| order / inventory / payment / notification | 768 MiB each | JVM heap = 60% of the cap |
| Kafka (KRaft, single node) | 1 GiB | heap 512 MiB |
| Postgres (one instance, a database per service) | 768 MiB | |
| Redis | 256 MiB | `maxmemory 192mb`, `allkeys-lru`, no persistence |
| Prometheus | 384 MiB | 5 s scrapes, storage capped at 2 days / 512 MB |
| Grafana | 256 MiB | |
| kafka-exporter | 64 MiB | |
| k6 (only while a load test runs) | 256 MiB | not started by `up` |

Measured with `docker stats` during the 40 orders/s load test: the stack peaked at **2.7 GiB**, and no
container went above 64% of its own cap.

## Architecture

_TODO: mermaid architecture diagram, module layout and the multi-module vs. multi-repo tradeoff._

## Event flow and saga

_TODO: mermaid sequence diagram of OrderCreated → StockReserved/Failed → PaymentRequested →
PaymentSucceeded/Failed → OrderConfirmed/Cancelled, including the StockReleaseRequested compensation._

## Reliability

_TODO: full write-up with diagram. Summary of what is implemented:_

- **Idempotent consumers.** Every handler claims `(event_id, consumer)` in a `processed_events` table
  in the same transaction as its business change; redelivered events are skipped. A Redis fast path
  answers "seen this event?" first, but **Postgres remains the durable dedup record**: if Redis is
  down or has evicted the entry, the Postgres claim still catches the duplicate
  (see [Cached vs. authoritative](#cached-vs-authoritative)).
- **Non-blocking retries.** `@RetryableTopic` (via the shared `@CommerceRetryableTopic`) with
  exponential backoff 1s → 2s → 4s; errors that can never succeed (`NonRetryableEventException`,
  deserialization failures) skip retries.
- **Dead-letter topics per consumer.** `<topic>-<service>-dlt`, with `/admin/dlq` endpoints on every
  service to list, inspect and replay.

### Demo: trigger and observe a DLQ scenario

_TODO: step-by-step walkthrough (payment TIMEOUT mode → retries → DLT → replay)._

## Data layer and consistency model

### Storage layout

- **Postgres:** one instance with a **separate database per service** (`orders`, `inventory`,
  `payments`, `notifications`), each with its own Flyway migrations. Postgres can't join across
  databases, so no service can reach into another's tables. One instance keeps the laptop footprint
  small; moving to four instances later is only a connection-string change.
- **Redis:** one instance shared by all services, used **only as a cache**. Every key is prefixed
  with the owning service's name.

### Transactionally consistent (inside one service)

Each state change is one local ACID transaction in the owning service's database:

| Operation | What commits atomically |
|---|---|
| Reserve stock (inventory) | row locks on every SKU (`SELECT … FOR UPDATE`, in SKU order so concurrent orders can't deadlock), stock moved available → reserved, reservation + items, dedup claim |
| Saga step (order) | order state transition (state machine + `@Version` optimistic lock), dedup claim |
| Payment result (payment) | payment row (unique per order), dedup claim |
| Every consumer | its business change + its `processed_events` claim |

Events are published only **after** the transaction commits, so no service ever hears about a change
that was rolled back. The opposite gap (commit succeeded, publish failed) is the one
[known limitation](#known-limitations).

### Eventually consistent (across services, via Kafka)

An order's overall outcome is eventually consistent. Between saga steps the services briefly and
legitimately disagree: inventory has already reserved stock while the order still says `CREATED`, or
payment has charged while the order still says `PAYMENT_PENDING`. The saga drives every order to a
terminal state (`CONFIRMED` or `CANCELLED`) and compensates (releases the reserved stock) when it ends
in failure. Each order's events are consumed in order because the orderId is the Kafka key, so they
all land on the same partition.

### Cached vs. authoritative

| Data | Authoritative (Postgres) | Cached in Redis | TTL | Cache used for decisions? |
|---|---|---|---|---|
| "event X was processed by consumer Y" | `processed_events`, PK `(event_id, consumer)` | `idem:<service>:<consumer>:<eventId>` | 10 min | Only as a positive hint: a hit skips the DB, a miss always asks Postgres |
| Stock of one SKU | `products` | `cache:inventory-service:products::<sku>` (JSON) | 60 s | **Never**: reservations always read locked rows in Postgres |
| Catalog list, orders, reservations, payments, notifications | their tables | not cached | – | – |

**Redis is purely a performance layer, not a correctness dependency.** Anything in it can disappear
at any moment (TTL expiry, LRU eviction, a restart, since it runs without persistence) and the system
stays correct:

- **Idempotency.** A fast-path marker is written only *after* the Postgres claim commits, so a hit
  always means a committed duplicate. Every other case (miss, expired, evicted, Redis down) falls
  through to the Postgres claim, whose primary key still rejects the duplicate and re-warms the
  marker.
- **Stock lookups.** A miss or a Redis error is served from Postgres.
- **Failing open, and fast.** Lettuce rejects commands while disconnected instead of queueing them,
  timeouts are 500 ms, and Redis is excluded from the health check, so an outage can't mark a service
  DOWN. Smoke-test step 7 stops Redis and asserts that duplicates are still caught, lookups still
  work and new orders still complete.

### TTL choices

- **Stock lookups: 60 s.** Normal freshness comes from explicit invalidation (below). The TTL is the
  safety net that bounds staleness if an invalidation is ever lost (a Redis blip during the evict, or
  the read/evict race). A product page showing stock up to a minute old is acceptable *because the
  cache is never consulted when reserving*: staleness can mislead a reader but can never oversell.
  A longer TTL would stretch that worst case; a much shorter one would mostly reduce hits on idle
  SKUs.
- **Idempotency markers: 10 min.** Redeliveries cluster in the first seconds to minutes (consumer
  rebalances, producer retries, the ~7 s retry-topic cycle). Rare late ones, such as a DLQ replay
  hours later, are handled by Postgres. Memory stays small: a marker costs about 320 bytes including
  Redis overhead (measured: 2,400 markers after a 400-order burst = 0.76 MB above Redis's startup
  baseline). At about 50 orders/s ≈ 300 consumed events/s, a 10-minute TTL keeps ~180k live markers,
  roughly 57 MB, well under the 192 MB `maxmemory`. Past that, `allkeys-lru` evicts, which only costs
  a Postgres lookup.

### Invalidation strategy (stock lookups)

Cache-aside with **evict-after-commit** on every write that changes a SKU's stock: reserve, release
(compensation), commit (order confirmed), restock and upsert.

- **Evict rather than update:** the next read repopulates from Postgres, so concurrent writers can't
  race to put different values into the cache.
- **After commit, not before:** evicting inside the transaction would let a concurrent reader
  repopulate the entry with the pre-commit stock, which would then stay stale for a full TTL.
- **Accepted residual race:** a reader that loaded the old row just before a commit can write it back
  just after the eviction. The 60 s TTL bounds that window.
- **Deliberately not cached:** the catalog list (`GET /api/products`). Every reservation changes some
  SKU in it, so under order traffic its hit rate would be near zero while every write paid an extra
  invalidation.

Try it (the 60 s TTL is configurable with `PRODUCT_CACHE_TTL`):

```bash
curl -s localhost:8082/api/products/SKU-007        # miss: loaded from Postgres, then cached
curl -s localhost:8082/api/products/SKU-007        # hit: served from Redis
docker compose exec redis redis-cli TTL cache:inventory-service:products::SKU-007
curl -s -X POST localhost:8082/api/products/SKU-007/restock \
     -H 'Content-Type: application/json' -d '{"quantity":5}'          # write: evicted after commit
docker compose exec redis redis-cli EXISTS cache:inventory-service:products::SKU-007   # -> 0
curl -s localhost:8082/actuator/prometheus | grep -E 'cache_(gets|removals)_total.*products'
```

Metrics: `cache_gets_total{cache="products",result="hit|miss"}`, `cache_removals_total`,
`commerce_idempotency_fastpath_total{result="hit|miss|error"}`,
`commerce_events_duplicates_total{detected_by="redis|postgres"}`, `commerce_cache_errors_total`.

## Observability

Prometheus scrapes all four services every 5 seconds. Grafana starts with the Prometheus datasource
and the **Commerce Platform** dashboard already provisioned from `infra/grafana/`; nothing to import.

| Tool | URL | Notes |
|---|---|---|
| Grafana | http://localhost:3000 | Opens on the dashboard without a login; `admin`/`admin` to edit |
| Prometheus | http://localhost:9090 | Ad-hoc PromQL, and **Status → Targets** shows every scrape target |

### What is instrumented

| Metric | Where | What it measures |
|---|---|---|
| `http_server_requests_seconds` | Spring Boot, histogram enabled | Server-side latency of every endpoint, per service |
| `commerce_order_creation_seconds` | `OrderMetrics` (order-service) | What the caller of `POST /api/orders` waits for: persist the order, commit, hand `OrderCreated` to the producer |
| `commerce_order_e2e_seconds{outcome,reason}` | `OrderMetrics` (order-service) | The whole saga: order created → terminal transition committed (`OrderConfirmed` or `OrderCancelled`). Recorded after commit, from a single clock |
| `commerce_kafka_consumer_processing_seconds{topic,outcome}` | `ListenerTimingInterceptor` (commerce-common) | Time inside each Kafka listener (dedup, business logic, commit), including retry and DLT listeners |
| `kafka_consumergroup_lag` | kafka-exporter | Consumer lag per group and topic, read from the broker, so it stays visible even when a consumer is down |

All timers are published as **histograms**, so P95/P99 are computed in Prometheus with
`histogram_quantile` over any time window and could be aggregated across instances. Kafka's
per-client metrics are switched off: they made up ~90% of all series (over 4,000 per service) and
added nothing the broker-side lag doesn't show.

### Reading the dashboard

- **Summary** (top row): figures for the **selected time range**. Narrow the time picker to one
  load-test run (the load-test script prints a link scoped to the run) and these panels show that
  run's order count, order-creation and end-to-end P95/P99, peak consumer lag, and P95/P99 per
  service. These are the numbers to quote.
- **HTTP**: request rate and P95/P99 latency per service over time.
- **Business latency**: the custom timers over time, plus saga outcomes per second (confirmed vs.
  cancelled, by reason).
- **Kafka consumers**: P95/P99 processing time and throughput per listener, and lag per consumer
  group. Lag that keeps climbing means a consumer can't keep up; flat at zero means it can.
- **Reliability and caching**: messages in dead-letter topics, duplicates skipped (and which layer
  caught them), stock-lookup cache hit ratio, and Redis fast-path results.

P95 means 95% of requests were faster than this value. Server-side percentiles are estimated from
histogram buckets (interpolated within a bucket, typically within about 10%); k6's client-side
percentiles are exact. In the time-series panels each point covers a ~20 s window, so when traffic is
low a single slow request can dominate a P99 point. Use the summary row over a whole run for headline
numbers.

### Running the load test

```bash
bash scripts/load-test.sh                          # 40 orders/s for 3 minutes (or: make load-test)
RATE=60 DURATION=5m bash scripts/load-test.sh      # heavier / longer
PAYMENT_FAILURE_RATE=0.2 bash scripts/load-test.sh # more declined payments -> more compensations
```

[k6](https://k6.io/) runs in a container on the compose network, so there's nothing to install and the
client-side timings don't include the host's port forwarding. Orders arrive at a **constant rate**
(open model), so a slowdown shows up as latency instead of quietly reducing the load. Each iteration
is one shopper: place an order, read that SKU's stock, and read the order 0.5 s later. 5% of payments
are declined (exercising the compensation path) and about 1% of orders target the 2-unit SKU
(exercising the out-of-stock path). The script prints k6's summary, saves it to `load-test/results/`,
fails if a threshold is crossed (P95 order creation over 500 ms, or more than 1% errors) and prints a
Grafana link for exactly that run.

### Measured results

One run on 2026-11-20: 40 orders/s for 3 minutes on a single laptop (Intel i7-1260P, 12 cores / 16
threads; Docker Desktop VM with 16 vCPUs and 8 GB), with everything (four services, Kafka, Postgres,
Redis, Prometheus, Grafana and k6) on the same machine.

- **Load:** 7,200 orders and 21,602 HTTP requests (119.7 req/s), 0 errors, all k6 thresholds passed.
- **Outcomes:** 6,788 confirmed, 353 cancelled after a declined payment (with compensation) and 59
  cancelled out of stock.
- **Consumer lag:** 0 at every 5-second scrape.

| Measurement | P50 | P95 | P99 |
|---|---|---|---|
| HTTP, order-service (server-side) | 6.0 ms | 19.5 ms | 45.6 ms |
| HTTP, inventory-service (server-side) | 4.1 ms | 17.2 ms | 42.6 ms |
| Order creation (`commerce_order_creation`) | 8.0 ms | 21.6 ms | 46.9 ms |
| Order → confirmed, end-to-end saga (`commerce_order_e2e`) | 84 ms | 562 ms | 1.05 s |
| Order → cancelled after a declined payment | 86 ms | 541 ms | 960 ms |
| Kafka listener processing, fastest to slowest of the 10 listeners | – | 18.5–58.5 ms | 30–87 ms |
| `POST /api/orders` as measured by k6 (client-side) | 10.0 ms | 31.6 ms | 66.6 ms |

How to read these:

- **Client vs. server:** k6's numbers are higher than the server-side ones because they also include
  serialization and the network hop between containers.
- **Slowest listener:** payment's (58.5 ms P95) includes the simulated gateway's 20 ms latency.
- **End-to-end tail:** the gap between P50 (84 ms) and P95 (562 ms) is mostly waiting, not work.
  Every listener's P95 is under 60 ms, but an order crosses four topics, and during bursts the
  containers together used up to ~1,400% of the laptop's 1,600% CPU. These are single-laptop numbers;
  services on their own machines would shrink the tail.
- **Stock-lookup cache:** its hit ratio was only 3% in this workload, and that's expected. Each order
  evicts its SKU twice (reserve and commit), and the test reads stock once per order, right after
  changing it. The cache pays off for read-heavy SKUs (product pages viewed far more often than bought),
  so don't quote a hit ratio from this test.

## Testing

_TODO_

## Known limitations

**Events can be lost if Kafka is unavailable at the moment of commit.** Services publish an event
only *after* their database transaction commits (so a rolled-back change is never announced). If
the commit succeeds but Kafka is unreachable at that exact moment, the send fails and that event is
lost: the database says the order moved on, but the next service never hears about it.

A **transactional outbox** would close this gap: the service writes the event into an `outbox`
table in the *same* database transaction as the state change, and a separate relay (a polling
publisher or CDC such as Debezium) publishes outbox rows to Kafka and marks them sent, retrying
until Kafka accepts them. That turns "commit, then hope the send works" into a guaranteed
at-least-once publication, which the idempotent consumers already handle safely. It was
deliberately scoped out to keep the project within its intended boundaries.

## What to say about this in an interview

_TODO_
