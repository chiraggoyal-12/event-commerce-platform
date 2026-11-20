# Event-Driven Commerce Platform

Four Spring Boot microservices (order, inventory, payment, notification) that cooperate **only via
Kafka events** to run an order saga with explicit compensation, at-least-once delivery made safe by
idempotent consumers, non-blocking retries and per-consumer dead-letter topics. Postgres is the
source of truth; Redis is a cache (idempotency fast path, stock lookups) that the system can lose
at any time without becoming incorrect. Micrometer, Prometheus and a provisioned Grafana dashboard
show request rates, P95/P99 latencies, saga latency and Kafka consumer lag, and a k6 load test
produces the numbers.

![Commerce Platform dashboard during the 40 orders/s load test](docs/images/grafana-dashboard.png)

**Contents:** [Quick start](#quick-start) · [Architecture](#architecture) ·
[Event flow and saga](#event-flow-and-saga) · [Reliability](#reliability) ·
[Data layer and consistency model](#data-layer-and-consistency-model) · [Observability](#observability) ·
[Testing](#testing) · [Known limitations](#known-limitations) ·
[What to say about this in an interview](#what-to-say-about-this-in-an-interview)

## Quick start

**Prerequisites:** Docker with Compose v2 and about 6 GB of memory for Docker. That's all you need to
run the stack, because Maven runs inside the image build. Running the tests also needs JDK 21
(`./mvnw` fetches Maven itself).

```bash
docker compose up -d --build --wait   # or: make up
bash scripts/smoke-test.sh            # or: make smoke — happy path, out of stock, compensation,
                                      #     duplicate delivery, DLQ, stock cache, Redis outage,
                                      #     observability stack
bash scripts/load-test.sh             # or: make load-test — 40 orders/s for 3 min, prints P95/P99
bash scripts/seed-data.sh             # or: make seed-data — reset catalog stock between demos
```

The demo catalog (ten SKUs with deep stock, plus `SKU-LIMITED` with 2 units for the out-of-stock path)
is seeded automatically by a Flyway migration on first start; `seed-data` restores those levels.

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

```mermaid
flowchart LR
    client(["Client / k6"])

    subgraph services["Spring Boot services"]
        order["order-service :8081<br/>order state machine,<br/>saga orchestrator"]
        inventory["inventory-service :8082<br/>stock, reservations"]
        payment["payment-service :8083<br/>gateway simulator"]
        notification["notification-service :8084<br/>emails (logged)"]
    end

    kafka[("Kafka (KRaft)<br/>9 business topics<br/>+ per-consumer retry/DLT topics")]

    subgraph pg["Postgres: one instance, a database per service"]
        ordersdb[("orders")]
        inventorydb[("inventory")]
        paymentsdb[("payments")]
        notificationsdb[("notifications")]
    end

    redis[("Redis<br/>idempotency fast path,<br/>stock-lookup cache")]

    subgraph obs["Observability"]
        prometheus["Prometheus"]
        exporter["kafka-exporter"]
        grafana["Grafana"]
    end

    client -- REST --> order
    client -- REST --> inventory
    order <--> kafka
    inventory <--> kafka
    payment <--> kafka
    kafka --> notification
    order --- ordersdb
    inventory --- inventorydb
    payment --- paymentsdb
    notification --- notificationsdb
    order -.- redis
    inventory -.- redis
    payment -.- redis
    notification -.- redis
    prometheus -.->|"scrapes /actuator/prometheus"| services
    exporter -.->|"consumer lag"| kafka
    prometheus -.-> exporter
    grafana --> prometheus
```

The services never call each other. All cross-service communication goes through Kafka, so any one
of them can be down or slow without breaking the others' APIs. Every service has its own database and
exposes REST endpoints (with Swagger UI) for its own data and for operations such as `/admin/dlq`.

### Module layout

| Module | Responsibility |
|---|---|
| `commerce-common` | The shared event contracts (Java records), plus the cross-cutting pieces every service gets through Spring Boot auto-configuration: after-commit event publisher, idempotency guard, retry policy (`@CommerceRetryableTopic`), DLQ admin endpoints, listener timing |
| `order-service` | REST API for orders, the order state machine, the saga orchestrator, business metrics |
| `inventory-service` | Catalog and stock, all-or-nothing reservations, stock-lookup cache |
| `payment-service` | Payment records and a gateway simulator (`SUCCESS` / `FAILURE` / `RANDOM` / `TIMEOUT`) |
| `notification-service` | Consumes `OrderConfirmed` / `OrderCancelled` and logs and stores an email record |
| `integration-tests` | End-to-end tests: all four services against Testcontainers |
| `infra/`, `load-test/`, `scripts/` | Postgres init, Prometheus and Grafana provisioning, the k6 script, smoke and load-test scripts |

### Multi-module monorepo vs. multi-repo

This is **one Maven multi-module repository**. Every service compiles against the same
`commerce-common` event records, so changing an event's shape breaks the build of every affected
service immediately, instead of breaking a consumer in production. One `docker compose up` runs
everything, and a cross-cutting change (for example, adding the idempotency guard to every consumer)
is a single commit.

The cost is coupling: services share a build and a release cadence. In an organisation where
separate teams own services, I'd split them into separate repositories (or keep the monorepo with
independent pipelines) and replace the shared module with versioned schemas. For example, Avro or
Protobuf in a schema registry with compatibility checks, so producers can't break consumers they
don't know about. For one team and one product, the monorepo's compile-time contract checking wins.

### Key design decisions

- **Orchestration, not choreography.** order-service owns the order state machine and decides every
  next step, including compensation. The saga's logic lives in one place
  ([`OrderSagaService`](order-service/src/main/java/dev/commerce/order/service/OrderSagaService.java)),
  and every step is visible as an event.
- **Inventory prices the order.** order-service never asks inventory for prices synchronously; the
  `StockReserved` reply carries them.
- **One topic per event type, keyed by orderId.** Each consumer handles a single payload type, and all
  of an order's events land on the same partition, so they're consumed in order.

## Event flow and saga

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant O as order-service
    participant K as Kafka
    participant I as inventory-service
    participant P as payment-service
    participant N as notification-service

    C->>O: POST /api/orders
    O-->>C: 202 Accepted (order CREATED)
    O->>K: OrderCreated
    K->>I: OrderCreated
    alt stock available (all lines reserved under row locks)
        I->>K: StockReserved (prices + total)
        K->>O: StockReserved
        Note over O: CREATED → PAYMENT_PENDING
        O->>K: PaymentRequested
        K->>P: PaymentRequested
        alt payment approved
            P->>K: PaymentSucceeded
            K->>O: PaymentSucceeded
            Note over O: PAYMENT_PENDING → CONFIRMED
            O->>K: OrderConfirmed
            K->>I: OrderConfirmed (reservation committed: units sold)
            K->>N: OrderConfirmed (confirmation email)
        else payment declined
            P->>K: PaymentFailed
            K->>O: PaymentFailed
            Note over O: PAYMENT_PENDING → CANCELLED
            O->>K: StockReleaseRequested (compensation)
            O->>K: OrderCancelled
            K->>I: StockReleaseRequested (units back to available)
            K->>N: OrderCancelled (cancellation email)
        end
    else insufficient stock or unknown SKU
        I->>K: StockReservationFailed
        K->>O: StockReservationFailed
        Note over O: CREATED → CANCELLED (nothing reserved, nothing to compensate)
        O->>K: OrderCancelled
        K->>N: OrderCancelled (cancellation email)
    end
```

The order state machine
([`OrderStatus`](order-service/src/main/java/dev/commerce/order/domain/OrderStatus.java)) allows
exactly four transitions. Anything else, such as a `PaymentSucceeded` arriving for an order that's
already `CANCELLED`, throws `InvalidOrderStateTransitionException`, which goes straight to the
dead-letter topic:

```mermaid
stateDiagram-v2
    [*] --> CREATED
    CREATED --> PAYMENT_PENDING: StockReserved
    CREATED --> CANCELLED: StockReservationFailed
    PAYMENT_PENDING --> CONFIRMED: PaymentSucceeded
    PAYMENT_PENDING --> CANCELLED: PaymentFailed (+ StockReleaseRequested)
    CONFIRMED --> [*]
    CANCELLED --> [*]
```

**Compensation is explicit.** When payment fails after stock was reserved, order-service publishes a
`StockReleaseRequested` command in the same transaction as the cancellation, rather than hoping
inventory infers it from `OrderCancelled`. The undo step is a visible, auditable event with its own
consumer, retries and DLT.

### Demo: the saga and its compensation

With the stack running (`smoke-test.sh` automates all of this, with assertions):

```bash
# Happy path: CREATED -> PAYMENT_PENDING -> CONFIRMED within a few hundred ms
ID=$(curl -s -X POST localhost:8081/api/orders -H 'Content-Type: application/json' \
  -d '{"customerEmail":"demo@example.com","items":[{"sku":"SKU-001","quantity":2}]}' | sed 's/.*"id":"\([^"]*\)".*/\1/')
curl -s localhost:8081/api/orders/$ID                     # status CONFIRMED, priced by inventory
curl -s localhost:8082/api/reservations/$ID               # COMMITTED
curl -s "localhost:8084/api/notifications?orderId=$ID"    # the confirmation email

# Compensation: make the payment gateway decline everything
curl -s -X PUT localhost:8083/api/payments/simulation -H 'Content-Type: application/json' -d '{"mode":"FAILURE"}'
ID=$(curl -s -X POST localhost:8081/api/orders -H 'Content-Type: application/json' \
  -d '{"customerEmail":"demo@example.com","items":[{"sku":"SKU-002","quantity":1}]}' | sed 's/.*"id":"\([^"]*\)".*/\1/')
curl -s localhost:8081/api/orders/$ID                     # CANCELLED, failureReason "Payment failed: ..."
curl -s localhost:8082/api/reservations/$ID               # RELEASED: the stock came back
curl -s -X PUT localhost:8083/api/payments/simulation -H 'Content-Type: application/json' -d '{"mode":"SUCCESS"}'

# Out of stock: SKU-LIMITED has only 2 units
curl -s -X POST localhost:8081/api/orders -H 'Content-Type: application/json' \
  -d '{"customerEmail":"demo@example.com","items":[{"sku":"SKU-LIMITED","quantity":5}]}'   # -> CANCELLED, no reservation
```

## Reliability

Kafka delivers **at least once**: after a rebalance, a crash or a producer retry, a consumer will see
the same event again. Every handler is built on that assumption. This is what happens to each record
a listener receives:

```mermaid
flowchart TD
    rec["Record arrives on a topic"] --> redis{"Redis fast path:<br/>eventId seen by this consumer?"}
    redis -- "hit" --> skip1["Skip: duplicate<br/>(no DB round trip)"]
    redis -- "miss or Redis down" --> claim{"BEGIN, then INSERT INTO processed_events<br/>ON CONFLICT DO NOTHING"}
    claim -- "0 rows" --> skip2["Skip: duplicate<br/>(re-warm the Redis marker)"]
    claim -- "1 row" --> work["Business logic in the same transaction"]
    work -- "success" --> commit["COMMIT claim + changes,<br/>then publish the next event,<br/>then write the Redis marker"]
    work -- "exception" --> rollback["ROLLBACK claim + changes<br/>(so the retry is not skipped)"]
    rollback --> retryable{"Can it ever succeed?"}
    retryable -- "yes: transient<br/>(e.g. gateway timeout)" --> retries["retry-0 → retry-1 → retry-2<br/>after 1 s, 2 s, 4 s<br/>(non-blocking retry topics)"]
    retries -- "still failing" --> dlt["topic-service-dlt"]
    retryable -- "no: NonRetryableEventException<br/>or a poison pill" --> dlt
    dlt --> admin["/admin/dlq: list, inspect, replay"]
```

- **Idempotent consumers.** Every handler claims `(event_id, consumer)` in a `processed_events` table
  in the **same transaction** as its business change
  ([`IdempotentConsumer`](commerce-common/src/main/java/dev/commerce/common/idempotency/IdempotentConsumer.java)).
  A redelivered event hits the primary key and is skipped. A handler that throws rolls back its claim
  together with its changes, so the retry is processed instead of being mistaken for a duplicate. Two
  concurrent deliveries serialize on the primary key and the work runs once (all of this is tested
  against a real Postgres). A Redis fast path answers "seen this event?" first, but **Postgres remains
  the durable dedup record**: if Redis is down or has evicted the entry, the Postgres claim still
  catches the duplicate (see [Cached vs. authoritative](#cached-vs-authoritative)). Business-level
  guards stay as a second line of defence: one reservation per order, one payment per order, and the
  state machine itself.
- **Non-blocking retries with exponential backoff.** Each `@KafkaListener` carries
  [`@CommerceRetryableTopic`](commerce-common/src/main/java/dev/commerce/common/messaging/CommerceRetryableTopic.java),
  a meta-annotation over Spring Kafka's `@RetryableTopic`. A failing record moves to
  `<topic>-<service>-retry-0/1/2` and is retried after 1 s, 2 s and 4 s, without blocking the records
  behind it on the original partition. Attempts and delays are configurable (`commerce.kafka.retry.*`).
- **No retries for failures that can never succeed.** `NonRetryableEventException`
  (`InvalidOrderStateTransitionException` and `OrderNotFoundException` extend it) and
  deserialization failures (poison pills) skip the retry topics and go straight to the DLT.
- **A dead-letter topic per consumer.** `<topic>-<service>-dlt`, for example
  `order.confirmed-inventory-service-dlt`. The service name in retry and DLT topic names matters:
  inventory and notification both consume `order.confirmed`, and with shared retry topics they would
  consume each other's retries. A poison pill keeps its original bytes, so it can still be inspected
  and replayed.
- **DLQ tooling on every service.** Replay republishes the original key, value and headers to the
  source topic, and is safe to repeat because consumers dedupe on eventId. The message stays in the
  DLT as an audit trail.

| Endpoint | Purpose |
|---|---|
| `GET /admin/dlq` | This service's dead-letter topics and message counts |
| `GET /admin/dlq/{topic}?limit=50` | Messages with root-cause exception, delivery attempts and payload |
| `POST /admin/dlq/{topic}/replay` | Replay every message to the source topic |
| `POST /admin/dlq/{topic}/replay/{partition}/{offset}` | Replay one message |

### Demo: trigger and observe a DLQ scenario

Payment's `TIMEOUT` mode makes the simulated gateway hang for 2 s and then throw, which is a
transient failure, so the message goes through every retry before landing in the DLT
(`smoke-test.sh` step 5 automates this):

```bash
# 1. Break the "gateway"
curl -s -X PUT localhost:8083/api/payments/simulation -H 'Content-Type: application/json' -d '{"mode":"TIMEOUT"}'

# 2. Place an order: stock is reserved, then the order waits in PAYMENT_PENDING
curl -s -X POST localhost:8081/api/orders -H 'Content-Type: application/json' \
  -d '{"customerEmail":"demo@example.com","items":[{"sku":"SKU-003","quantity":1}]}'

# 3. Watch payment-service retry (1 s, 2 s, 4 s) and dead-letter the request after ~15 s
docker compose logs -f payment-service | grep -E "timed out|retry|dlt"

# 4. Inspect it: root cause PaymentGatewayTimeoutException, attempts=4, the original payload
curl -s localhost:8083/admin/dlq
curl -s localhost:8083/admin/dlq/payment.requested-payment-service-dlt

# 5. Fix the gateway and replay the message (partition/offset from step 4): the order completes
curl -s -X PUT localhost:8083/api/payments/simulation -H 'Content-Type: application/json' -d '{"mode":"SUCCESS"}'
curl -s -X POST localhost:8083/admin/dlq/payment.requested-payment-service-dlt/replay/0/0
curl -s localhost:8081/api/orders/<orderId>               # -> CONFIRMED
```

The dashboard's **Dead-letter topics** panel shows the message arriving, and replaying it a second
time changes nothing: the payment consumer recognises the eventId (one payment row, one email).
Business rejections take the short path. For example, a `PaymentSucceeded` for a cancelled order
lands in `payment.succeeded-order-service-dlt` after a single attempt.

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

The screenshot at the top of this README is this dashboard, scoped to the measured load-test run.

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

```bash
./mvnw test      # unit tests (63); Docker only for IdempotentConsumerTest, which is skipped without it
./mvnw verify    # + end-to-end integration tests (needs Docker, but NOT the docker-compose stack)
```

(`mvnw.cmd` on Windows cmd. On this laptop `./mvnw clean verify` takes about 85 s, 45 s of it the
integration tests including their containers.)

| Test | Kind | What it proves |
|---|---|---|
| [`OrderStatusTest`](order-service/src/test/java/dev/commerce/order/domain/OrderStatusTest.java) | unit | The full 4×4 transition matrix: the 4 saga transitions are allowed, all 12 other pairs are rejected |
| [`OrderTest`](order-service/src/test/java/dev/commerce/order/domain/OrderTest.java) | unit | The aggregate's happy path, both cancellation paths, and illegal transitions such as `CANCELLED → CONFIRMED`, which throw `InvalidOrderStateTransitionException` (a `NonRetryableEventException`, hence straight to the DLT) and leave the order unchanged |
| [`IdempotentConsumerTest`](commerce-common/src/test/java/dev/commerce/common/idempotency/IdempotentConsumerTest.java) | real Postgres (Testcontainers) | Skip path, do-the-work path, and that a failure inside the handler rolls back the `processed_events` row **with** the business change, so the retry is processed. Also: Redis hit skips Postgres, Redis outage falls back to Postgres, the marker is written only after commit, and two concurrent deliveries run the work exactly once |
| [`RedisProcessedEventCacheTest`](commerce-common/src/test/java/dev/commerce/common/idempotency/RedisProcessedEventCacheTest.java) | unit | The Redis wrapper never throws, and keys are namespaced per service (otherwise inventory's marker would suppress notification's email) |
| [`ListenerTimingInterceptorTest`](commerce-common/src/test/java/dev/commerce/common/metrics/ListenerTimingInterceptorTest.java) | unit | Per-listener processing time is published as Prometheus histogram buckets; retry-topic backoff pauses aren't counted |
| [`DeadLetterTopicsTest`](commerce-common/src/test/java/dev/commerce/common/messaging/DeadLetterTopicsTest.java) | unit | DLT naming; the admin endpoint only touches its own service's DLTs |
| [`PaymentGatewaySimulatorTest`](payment-service/src/test/java/dev/commerce/payment/simulation/PaymentGatewaySimulatorTest.java) | unit | All four modes. `RANDOM` declines the configured share (checked over 20,000 charges), `TIMEOUT` throws a *retryable* exception after the timeout, runtime updates are clamped |
| [`PaymentServiceTest`](payment-service/src/test/java/dev/commerce/payment/service/PaymentServiceTest.java) | unit | A duplicate request never reaches the gateway (no double charge); a gateway timeout propagates for retry and records nothing |
| [`OrderFlowIT`](integration-tests/src/test/java/dev/commerce/it/OrderFlowIT.java) | end-to-end (Testcontainers Kafka + Postgres + Redis) | Starts the **four real services** in one JVM and drives three flows through the REST API: happy path, payment failure with compensation (stock released, order cancelled), and out of stock. Each test asserts the final state in every service's own database **and** the exact sequence of events published to Kafka (no missing, duplicate or wrong-branch events) |

On top of that, `scripts/smoke-test.sh` runs 35 assertions against the real docker-compose stack:
saga paths, duplicate delivery, DLQ with replay, stock cache, a Redis outage and the observability
stack. `scripts/load-test.sh` measures performance.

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

Also out of scope for a local demo: high availability (single-broker Kafka, one Postgres, one
Redis), authentication (including on `/admin/dlq`), and versioned event schemas (the shared
`commerce-common` module plays that role, see
[Multi-module monorepo vs. multi-repo](#multi-module-monorepo-vs-multi-repo)).

## What to say about this in an interview

**The one-liner.** "It's an order saga across four Spring Boot services that only talk through
Kafka. The happy path is the easy part; the interesting part is what happens when a message is
delivered twice, a dependency is slow, or a step fails halfway through. Then I proved it with tests
and real load numbers."

**Reliability.** "Kafka is at-least-once, so every consumer will eventually see a duplicate. Each
handler claims the event ID in a `processed_events` table inside the same transaction as its business
change. A duplicate hits the primary key and is skipped. If the handler throws, the claim rolls back
with it, so the retry isn't wrongly skipped; I have a test against real Postgres for exactly that,
and one where two concurrent deliveries run the work once. Transient failures go to retry topics with
1, 2 and 4-second backoff, so they don't block the partition. Failures that can never succeed, like
an illegal state transition, skip the retries and go straight to a per-consumer dead-letter topic,
with an admin endpoint to inspect and replay. Replays are safe because of the same idempotency claim."

**Consistency.** "Inside a service everything is ACID: reserving stock locks the product rows in a
fixed order and writes the reservation in one transaction. Across services it's eventually
consistent: the saga drives every order to confirmed or cancelled, and if payment fails after stock
was reserved, the orchestrator emits an explicit `StockReleaseRequested`, so the undo is a visible
event rather than a side effect. Events go out after commit, so I never announce something that
rolled back. The remaining gap, a crash between commit and publish, is what a transactional outbox
would close. I scoped that out and documented it."

**Why not Kafka transactions / exactly-once?** "Kafka's exactly-once covers consume-transform-produce
between Kafka topics, but my side effects land in Postgres. The standard answer there is at-least-once
delivery plus an idempotency key stored in the same database transaction, and that's what this does."

**Caching.** "Redis sits in front of two things, and it's not a correctness dependency for either.
The idempotency fast path writes its marker only after the Postgres commit, so a hit always means a
real duplicate; a miss or a Redis outage falls back to the database. The stock cache is evicted after
commit on every write and has a 60-second TTL as a safety net, and reservations never read it. The
smoke test literally stops Redis mid-run and checks that duplicates are still caught and orders still
complete."

**Observability and numbers.** "Three custom histograms: order creation; end-to-end saga latency,
recorded after the final commit; and per-listener processing time, collected by a Kafka record
interceptor so I didn't touch listener code. Consumer lag comes from the broker, not the consumers,
so it's visible even when a service is down. On my laptop, at 40 orders a second for three minutes:
zero errors, order creation P95 21.6 ms, end-to-end saga P95 562 ms, consumer lag zero. The saga's
tail was CPU contention on one machine, not slow handlers, and the dashboard showed that."

**Two bugs I found in my own dashboard, and how.**

1. "The dashboard said **7,394 orders; k6 said 7,200.** Prometheus's `increase()` extrapolates the
   counter's growth out to the edges of the time window: about 193 seconds of samples stretched over a
   198-second window, a 2.7% overcount. Before quoting any number I cross-checked it against the load
   generator. I changed the panel to the exact difference between the first and last counter samples,
   and made the load-test link start 10 seconds early so it includes a pre-run sample. After that it
   matched exactly. Lesson: never quote a count from `increase()` over a short window."
2. "Consumer lag showed **negative values.** The exporter computes lag as the log-end offset minus the
   group's committed offset, but it reads those two at slightly different moments. Under load the
   consumer can commit in between, so lag goes briefly negative. I clamped it at zero in the queries
   and wrote down why, rather than letting a 'mean lag of -8' sit on the dashboard."

Other debugging stories, if asked: every retry and DLT topic had silently been created with one
partition, which funnelled all retries through partition 0. I found it from a single warning line
during a test and fixed it by matching the main topics' partition count. And Kafka 3.9 refused to
start under Testcontainers' Kafka helper because its controller listener was advertised as
`0.0.0.0`, so the integration test configures the broker the same way docker-compose does.

**Trade-offs I'd mention unprompted:** orchestration vs. choreography (one place for saga logic vs.
looser coupling); a monorepo with a shared contracts module vs. versioned schemas; one Postgres
instance with a database per service vs. separate instances; and evict-after-commit caching, which
is simple and correct but has a low hit rate for SKUs that are written about as often as they're read.
