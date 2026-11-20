package dev.commerce.common.idempotency;

import dev.commerce.events.DomainEvent;
import dev.commerce.events.OrderConfirmed;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The idempotency guard against a real Postgres (Testcontainers). The properties under test, such as
 * rollback of the claim, ON CONFLICT DO NOTHING and blocking on the primary key, are database
 * guarantees, so a mocked database would prove nothing. Skipped automatically when Docker isn't
 * available.
 */
@Testcontainers(disabledWithoutDocker = true)
class IdempotentConsumerTest {

    private static final String CONSUMER = "order.confirmed";

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    private static JdbcTemplate jdbc;
    private static DataSourceTransactionManager txManager;

    private RecordingCache cache;
    private SimpleMeterRegistry meters;
    private IdempotentConsumer idempotent;

    @BeforeAll
    static void createSchema() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        jdbc = new JdbcTemplate(dataSource);
        txManager = new DataSourceTransactionManager(dataSource);
        // Same DDL as every service's processed_events migration.
        jdbc.execute("""
                create table processed_events (
                    event_id     uuid         not null,
                    consumer     varchar(100) not null,
                    event_type   varchar(100) not null,
                    processed_at timestamptz  not null,
                    primary key (event_id, consumer)
                )""");
        // Stands in for a handler's business table (e.g. reservations, payments).
        jdbc.execute("create table shipments (order_id uuid primary key)");
    }

    @BeforeEach
    void setUp() {
        jdbc.execute("truncate processed_events, shipments");
        cache = new RecordingCache();
        meters = new SimpleMeterRegistry();
        idempotent = new IdempotentConsumer(jdbc, new TransactionTemplate(txManager), cache, meters);
    }

    // ------------------------------------------------------------------ the three core paths

    @Test
    void newEventRunsTheWorkAndIsRecorded() {
        DomainEvent event = newEvent();

        boolean ran = idempotent.process(CONSUMER, event, () -> ship(event));

        assertThat(ran).isTrue();
        assertThat(claims(event)).isEqualTo(1);
        assertThat(shipments(event)).isEqualTo(1);
        assertThat(cache.isMarked(event)).isTrue();
    }

    @Test
    void alreadyProcessedEventIsSkipped() {
        DomainEvent event = newEvent();
        AtomicInteger runs = new AtomicInteger();
        RecordingCache freshCache = new RecordingCache(); // e.g. the Redis marker expired or was evicted
        IdempotentConsumer withoutMarker = new IdempotentConsumer(jdbc, new TransactionTemplate(txManager), freshCache, meters);

        idempotent.process(CONSUMER, event, runs::incrementAndGet);
        boolean ranAgain = withoutMarker.process(CONSUMER, event, runs::incrementAndGet);

        assertThat(ranAgain).isFalse();
        assertThat(runs).hasValue(1);
        assertThat(claims(event)).isEqualTo(1);
        assertThat(duplicates("postgres")).isEqualTo(1);
        assertThat(freshCache.isMarked(event)).as("Postgres hit re-warms the fast path").isTrue();
    }

    @Test
    void failureInsideTheHandlerRollsBackTheClaimSoTheRetryIsProcessed() {
        DomainEvent event = newEvent();

        assertThatThrownBy(() -> idempotent.process(CONSUMER, event, () -> {
            ship(event);
            throw new IllegalStateException("downstream call timed out");
        })).isInstanceOf(IllegalStateException.class);

        assertThat(claims(event)).as("processed_events row rolled back").isZero();
        assertThat(shipments(event)).as("business change rolled back with it").isZero();
        assertThat(cache.isMarked(event)).as("no fast-path marker for work that never committed").isFalse();

        // Kafka redelivers (or a retry topic / DLQ replay does): it must NOT be skipped as a duplicate.
        boolean ran = idempotent.process(CONSUMER, event, () -> ship(event));

        assertThat(ran).isTrue();
        assertThat(claims(event)).isEqualTo(1);
        assertThat(shipments(event)).isEqualTo(1);
    }

    // ------------------------------------------------------------------ the Redis fast path

    @Test
    void redisHitSkipsWithoutTouchingPostgres() {
        DomainEvent event = newEvent();
        cache.mark(event);
        AtomicInteger runs = new AtomicInteger();

        boolean ran = idempotent.process(CONSUMER, event, runs::incrementAndGet);

        assertThat(ran).isFalse();
        assertThat(runs).hasValue(0);
        assertThat(claims(event)).as("no claim attempted").isZero();
        assertThat(duplicates("redis")).isEqualTo(1);
    }

    @Test
    void redisOutageFallsBackToPostgres() {
        DomainEvent event = newEvent();
        cache.unavailable = true;
        AtomicInteger runs = new AtomicInteger();

        idempotent.process(CONSUMER, event, runs::incrementAndGet);
        boolean ranAgain = idempotent.process(CONSUMER, event, runs::incrementAndGet);

        assertThat(ranAgain).isFalse();
        assertThat(runs).hasValue(1);
        assertThat(duplicates("postgres")).isEqualTo(1);
    }

    @Test
    void fastPathMarkerIsWrittenOnlyAfterCommit() {
        DomainEvent event = newEvent();
        AtomicBoolean markedDuringWork = new AtomicBoolean(true);

        idempotent.process(CONSUMER, event, () -> markedDuringWork.set(cache.isMarked(event)));

        assertThat(markedDuringWork).as("not marked while the transaction was open").isFalse();
        assertThat(cache.isMarked(event)).as("marked once committed").isTrue();
    }

    // ------------------------------------------------------------------ atomicity and concurrency

    @Test
    void claimAndBusinessChangeCommitTogether() {
        DomainEvent event = newEvent();

        idempotent.process(CONSUMER, event, () -> ship(event));

        // Both rows exist, written by the same transaction.
        assertThat(jdbc.queryForObject("""
                select count(*) from processed_events p join shipments s on s.order_id = ?
                where p.event_id = ? and p.consumer = ?""", Integer.class, event.orderId(), event.eventId(), CONSUMER))
                .isEqualTo(1);
    }

    @Test
    void concurrentDeliveriesOfTheSameEventRunTheWorkOnce() throws Exception {
        DomainEvent event = newEvent();
        CountDownLatch firstClaimed = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        AtomicInteger runs = new AtomicInteger();
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<Boolean> first = pool.submit(() -> idempotent.process(CONSUMER, event, () -> {
                runs.incrementAndGet();
                firstClaimed.countDown();
                await(releaseFirst); // hold the transaction (and its uncommitted claim) open
            }));
            assertThat(firstClaimed.await(10, TimeUnit.SECONDS)).isTrue();

            Future<Boolean> second = pool.submit(() -> idempotent.process(CONSUMER, event, runs::incrementAndGet));
            Thread.sleep(300);
            assertThat(second.isDone()).as("second claim blocks on the primary key while the first is open").isFalse();

            releaseFirst.countDown();
            assertThat(first.get(10, TimeUnit.SECONDS)).isTrue();
            assertThat(second.get(10, TimeUnit.SECONDS)).isFalse();
            assertThat(runs).hasValue(1);
            assertThat(claims(event)).isEqualTo(1);
        } finally {
            pool.shutdownNow();
        }
    }

    // ------------------------------------------------------------------ payment's pre-check

    @Test
    void isDuplicateReportsProcessedEventsAndWarmsTheCache() {
        DomainEvent event = newEvent();
        assertThat(idempotent.isDuplicate(CONSUMER, event)).isFalse();

        idempotent.process(CONSUMER, event, () -> { });
        RecordingCache freshCache = new RecordingCache();
        IdempotentConsumer withoutMarker = new IdempotentConsumer(jdbc, new TransactionTemplate(txManager), freshCache, meters);

        assertThat(withoutMarker.isDuplicate(CONSUMER, event)).isTrue();
        assertThat(freshCache.isMarked(event)).isTrue();
    }

    // ------------------------------------------------------------------ helpers

    private static DomainEvent newEvent() {
        return OrderConfirmed.of(UUID.randomUUID(), "jane@example.com", new BigDecimal("10.00"), Instant.now());
    }

    private void ship(DomainEvent event) {
        jdbc.update("insert into shipments (order_id) values (?)", event.orderId());
    }

    private int claims(DomainEvent event) {
        return jdbc.queryForObject("select count(*) from processed_events where event_id = ? and consumer = ?",
                Integer.class, event.eventId(), CONSUMER);
    }

    private int shipments(DomainEvent event) {
        return jdbc.queryForObject("select count(*) from shipments where order_id = ?", Integer.class, event.orderId());
    }

    private double duplicates(String detectedBy) {
        Counter counter = meters.find("commerce.events.duplicates").tag("detected_by", detectedBy).counter();
        return counter == null ? 0 : counter.count();
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** In-memory stand-in for the Redis fast path that records what was marked. */
    static final class RecordingCache implements ProcessedEventCache {

        private final Set<String> marked = ConcurrentHashMap.newKeySet();
        volatile boolean unavailable;

        @Override
        public Lookup lookup(String consumer, UUID eventId) {
            if (unavailable) {
                return Lookup.ERROR;
            }
            return marked.contains(consumer + ":" + eventId) ? Lookup.HIT : Lookup.MISS;
        }

        @Override
        public void markProcessed(String consumer, UUID eventId) {
            if (!unavailable) {
                marked.add(consumer + ":" + eventId);
            }
        }

        void mark(DomainEvent event) {
            markProcessed(CONSUMER, event.eventId());
        }

        boolean isMarked(DomainEvent event) {
            return marked.contains(CONSUMER + ":" + event.eventId());
        }
    }
}
