# Event-Driven Commerce Platform

> **Work in progress.** This README is a skeleton that is filled in as each build stage lands.
> Sections marked _TODO_ are completed in the final documentation pass.

Four Spring Boot microservices (order, inventory, payment, notification) that cooperate **only via
Kafka events** to run an order saga with explicit compensation, at-least-once delivery made safe by
idempotent consumers, non-blocking retries and per-consumer dead-letter topics. Postgres is the
source of truth; Redis is a cache (idempotency fast path, stock lookups) that the system can lose
at any time without becoming incorrect.

## Quick start

Only Docker is required on the host (Maven runs inside the image build).

```bash
docker compose up -d --build --wait   # or: make up
bash scripts/smoke-test.sh            # or: make smoke — happy path, out of stock, compensation,
                                      #     duplicate delivery, DLQ, stock cache, Redis outage
```

The Makefile is a convenience wrapper; on Windows without `make`, run the commands above from Git Bash.

| Service | Port | Swagger UI |
|---|---|---|
| order-service | 8081 | http://localhost:8081/swagger-ui.html |
| inventory-service | 8082 | http://localhost:8082/swagger-ui.html |
| payment-service | 8083 | http://localhost:8083/swagger-ui.html |
| notification-service | 8084 | http://localhost:8084/swagger-ui.html |

Infrastructure: Kafka `localhost:9092`, Postgres `localhost:5432` (user/password `commerce`),
Redis `localhost:6379`.

### Resource budget

Every container has a hard memory cap, so the whole stack is bounded at **5 GiB** and fits on a
16 GB laptop next to an IDE:

| Container | Memory cap | Notes |
|---|---|---|
| order / inventory / payment / notification | 768 MiB each | JVM heap = 60% of the cap |
| Kafka (KRaft, single node) | 1 GiB | heap 512 MiB |
| Postgres (one instance, a database per service) | 768 MiB | |
| Redis | 256 MiB | `maxmemory 192mb`, `allkeys-lru`, no persistence |

Measured with `docker stats`: about 1.8 GiB idle, and a peak of 2.4 GiB during a 400-order burst. No
container went above 60% of its own cap.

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

_TODO: Prometheus, Grafana dashboard, load test, how to read P95/P99._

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
