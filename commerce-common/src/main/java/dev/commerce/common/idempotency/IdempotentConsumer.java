package dev.commerce.common.idempotency;

import dev.commerce.events.DomainEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Exactly-once <em>effects</em> on top of Kafka's at-least-once delivery.
 *
 * <h2>Source of truth: Postgres</h2>
 * In ONE database transaction we claim the event's id in {@code processed_events} (primary key
 * {@code (event_id, consumer)}) and run the handler's work:
 * <ul>
 *   <li>Claim succeeds: the work runs. If it throws, the transaction rolls back <em>including the
 *       claim</em>, so a retry or a DLQ replay can process the event again.</li>
 *   <li>Claim hits the primary key: the event was already processed, so the work is skipped.</li>
 * </ul>
 * Two concurrent deliveries of the same event serialize on the primary key: the second insert waits
 * for the first transaction, then becomes a no-op.
 *
 * <h2>Fast path: Redis</h2>
 * Before touching Postgres we ask the {@link ProcessedEventCache}. A marker is written there only
 * <b>after</b> the claim commits (or when Postgres reports a duplicate), so:
 * <ul>
 *   <li><b>Hit</b> means the claim definitely committed, so we skip with no DB round trip.</li>
 *   <li><b>Miss, expired/evicted entry, or Redis down</b>: fall through to the Postgres claim, which
 *       still catches the duplicate.</li>
 * </ul>
 * Redis can therefore make duplicate detection cheaper, but can never make it wrong.
 */
public class IdempotentConsumer {

    private static final Logger log = LoggerFactory.getLogger(IdempotentConsumer.class);

    private static final String CLAIM_SQL = """
            insert into processed_events (event_id, consumer, event_type, processed_at)
            values (?, ?, ?, now())
            on conflict do nothing
            """;

    private static final String EXISTS_SQL =
            "select exists (select 1 from processed_events where event_id = ? and consumer = ?)";

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final ProcessedEventCache cache;
    private final MeterRegistry meterRegistry;

    public IdempotentConsumer(JdbcTemplate jdbc, TransactionTemplate tx, ProcessedEventCache cache,
                              MeterRegistry meterRegistry) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.cache = cache;
        this.meterRegistry = meterRegistry;
    }

    /**
     * Runs {@code work} at most once per (event, consumer), atomically with recording the event.
     *
     * @return {@code true} if the work ran, {@code false} if the event was a duplicate
     */
    public boolean process(String consumer, DomainEvent event, Runnable work) {
        if (fastPathHit(consumer, event)) {
            return false;
        }
        return claimAndRun(consumer, event, work);
    }

    /**
     * Read-only duplicate check for handlers that must do slow, non-transactional work (e.g. calling
     * a payment gateway) <em>before</em> opening the transaction. Follow it with
     * {@link #claimAndRun}, whose claim remains the authoritative guard.
     */
    public boolean isDuplicate(String consumer, DomainEvent event) {
        if (fastPathHit(consumer, event)) {
            return true;
        }
        if (Boolean.TRUE.equals(jdbc.queryForObject(EXISTS_SQL, Boolean.class, event.eventId(), consumer))) {
            cache.markProcessed(consumer, event.eventId());
            recordDuplicate(consumer, event, "postgres");
            return true;
        }
        return false;
    }

    /** The authoritative path: claim in Postgres and run the work in the same transaction. */
    public boolean claimAndRun(String consumer, DomainEvent event, Runnable work) {
        Boolean ran = tx.execute(status -> {
            int claimed = jdbc.update(CLAIM_SQL, event.eventId(), consumer, event.getClass().getSimpleName());
            if (claimed == 0) {
                return false;
            }
            work.run();
            // Only after COMMIT: a marker in Redis must never exist for work that rolled back,
            // otherwise a retry would wrongly skip the event.
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    cache.markProcessed(consumer, event.eventId());
                }
            });
            return true;
        });
        if (Boolean.TRUE.equals(ran)) {
            return true;
        }
        // Postgres caught a duplicate the cache didn't know about (expired, evicted, or Redis was
        // down): warm the fast path so the next redelivery skips the DB.
        cache.markProcessed(consumer, event.eventId());
        recordDuplicate(consumer, event, "postgres");
        return false;
    }

    private boolean fastPathHit(String consumer, DomainEvent event) {
        if (cache.lookup(consumer, event.eventId()) != ProcessedEventCache.Lookup.HIT) {
            return false;
        }
        recordDuplicate(consumer, event, "redis");
        return true;
    }

    private void recordDuplicate(String consumer, DomainEvent event, String detectedBy) {
        log.info("Duplicate {} eventId={} orderId={} ignored by {} (detected by {})",
                event.getClass().getSimpleName(), event.eventId(), event.orderId(), consumer, detectedBy);
        if (meterRegistry != null) {
            Counter.builder("commerce.events.duplicates")
                    .description("Re-delivered events skipped by the idempotency guard")
                    .tag("consumer", consumer)
                    .tag("event", event.getClass().getSimpleName())
                    .tag("detected_by", detectedBy)
                    .register(meterRegistry)
                    .increment();
        }
    }
}
