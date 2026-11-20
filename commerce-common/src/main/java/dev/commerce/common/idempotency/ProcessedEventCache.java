package dev.commerce.common.idempotency;

import java.util.UUID;

/**
 * Fast-path lookup in front of the authoritative {@code processed_events} table.
 * <p>
 * The cache is <b>only a performance layer</b>. Implementations must never throw and must never
 * claim an event was processed unless its Postgres claim actually committed. A miss, an expired or
 * evicted entry, or an unavailable cache all mean "ask Postgres".
 */
public interface ProcessedEventCache {

    enum Lookup {
        /** Seen before: the event's claim committed in Postgres. Safe to skip without a DB round trip. */
        HIT,
        /** Not in the cache: may still be a duplicate, so Postgres decides. */
        MISS,
        /** Cache unavailable: treated exactly like a miss (fail open to Postgres). */
        ERROR
    }

    Lookup lookup(String consumer, UUID eventId);

    /** Call only after the event's Postgres claim has committed. Failures are swallowed. */
    void markProcessed(String consumer, UUID eventId);
}
