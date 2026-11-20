package dev.commerce.common.idempotency;

import java.util.UUID;

/** Used when the Redis fast path is disabled ({@code commerce.idempotency.cache.enabled=false}): every check goes to Postgres. */
public class NoOpProcessedEventCache implements ProcessedEventCache {

    @Override
    public Lookup lookup(String consumer, UUID eventId) {
        return Lookup.MISS;
    }

    @Override
    public void markProcessed(String consumer, UUID eventId) {
        // nothing to do
    }
}
