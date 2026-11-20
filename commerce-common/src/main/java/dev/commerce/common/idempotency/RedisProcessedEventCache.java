package dev.commerce.common.idempotency;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Redis-backed fast path for the idempotency check.
 * <p>
 * Key: {@code idem:<service>:<consumer>:<eventId>}, value {@code "1"}, with a short TTL (default 10 min,
 * which covers the usual redelivery window: rebalances, producer retries, retry topics). The service
 * name is part of the key because one Redis is shared by all services and two of them use the same
 * consumer name ({@code order.confirmed}). Without it, inventory marking an event would make
 * notification skip it.
 * <p>
 * Every Redis failure is caught: lookups report {@link Lookup#ERROR} (callers fall through to
 * Postgres) and writes are dropped. Warnings are rate-limited so an outage doesn't flood the logs.
 * <p>
 * Metric: {@code commerce.idempotency.fastpath{consumer, result=hit|miss|error}}.
 */
public class RedisProcessedEventCache implements ProcessedEventCache {

    private static final Logger log = LoggerFactory.getLogger(RedisProcessedEventCache.class);
    private static final long WARN_INTERVAL_MS = 30_000;

    private final StringRedisTemplate redis;
    private final String keyPrefix;
    private final Duration ttl;
    private final MeterRegistry meterRegistry;
    private final AtomicLong lastWarnAt = new AtomicLong();

    public RedisProcessedEventCache(StringRedisTemplate redis, String serviceName, Duration ttl,
                                    MeterRegistry meterRegistry) {
        this.redis = redis;
        this.keyPrefix = "idem:" + serviceName + ":";
        this.ttl = ttl;
        this.meterRegistry = meterRegistry;
    }

    @Override
    public Lookup lookup(String consumer, UUID eventId) {
        Lookup result;
        try {
            result = Boolean.TRUE.equals(redis.hasKey(key(consumer, eventId))) ? Lookup.HIT : Lookup.MISS;
        } catch (RuntimeException e) {
            warn("lookup", e);
            result = Lookup.ERROR;
        }
        if (meterRegistry != null) {
            Counter.builder("commerce.idempotency.fastpath")
                    .description("Redis fast-path idempotency lookups (miss/error fall through to Postgres)")
                    .tag("consumer", consumer)
                    .tag("result", result.name().toLowerCase())
                    .register(meterRegistry)
                    .increment();
        }
        return result;
    }

    @Override
    public void markProcessed(String consumer, UUID eventId) {
        try {
            redis.opsForValue().set(key(consumer, eventId), "1", ttl);
        } catch (RuntimeException e) {
            warn("write", e);
            if (meterRegistry != null) {
                Counter.builder("commerce.idempotency.fastpath.write.errors")
                        .description("Failed writes of fast-path markers (harmless: Postgres still dedupes)")
                        .tag("consumer", consumer)
                        .register(meterRegistry)
                        .increment();
            }
        }
    }

    String key(String consumer, UUID eventId) {
        return keyPrefix + consumer + ":" + eventId;
    }

    private void warn(String operation, RuntimeException e) {
        long now = System.currentTimeMillis();
        long last = lastWarnAt.get();
        if (now - last >= WARN_INTERVAL_MS && lastWarnAt.compareAndSet(last, now)) {
            log.warn("Redis idempotency fast path unavailable ({} failed: {}); falling back to Postgres. "
                    + "Further failures are logged at DEBUG for {}s.", operation, e.toString(), WARN_INTERVAL_MS / 1000);
        } else {
            log.debug("Redis idempotency fast path {} failed: {}", operation, e.toString());
        }
    }
}
