package dev.commerce.inventory.cache;

import io.micrometer.core.instrument.Metrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cache.Cache;
import org.springframework.cache.interceptor.CacheErrorHandler;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Makes the cache optional: a failed GET is treated as a miss (the method runs and Postgres
 * answers), and failed PUT/EVICT/CLEAR calls are logged and counted instead of failing the request.
 * Spring's default handler rethrows, which would turn a Redis outage into 500s on every lookup.
 * Warnings are rate-limited; the counter {@code commerce.cache.errors{cache, operation}} shows the rest.
 */
public class FailOpenCacheErrorHandler implements CacheErrorHandler {

    private static final Logger log = LoggerFactory.getLogger(FailOpenCacheErrorHandler.class);
    private static final long WARN_INTERVAL_MS = 30_000;

    private final AtomicLong lastWarnAt = new AtomicLong();

    @Override
    public void handleCacheGetError(RuntimeException exception, Cache cache, Object key) {
        onError("get", cache, key, exception);
    }

    @Override
    public void handleCachePutError(RuntimeException exception, Cache cache, Object key, Object value) {
        onError("put", cache, key, exception);
    }

    @Override
    public void handleCacheEvictError(RuntimeException exception, Cache cache, Object key) {
        onError("evict", cache, key, exception);
    }

    @Override
    public void handleCacheClearError(RuntimeException exception, Cache cache) {
        onError("clear", cache, null, exception);
    }

    static void count(String cacheName, String operation) {
        Metrics.counter("commerce.cache.errors", "cache", cacheName, "operation", operation).increment();
    }

    private void onError(String operation, Cache cache, Object key, RuntimeException e) {
        count(cache.getName(), operation);
        long now = System.currentTimeMillis();
        long last = lastWarnAt.get();
        if (now - last >= WARN_INTERVAL_MS && lastWarnAt.compareAndSet(last, now)) {
            log.warn("Cache '{}' {} failed for key {} ({}); serving from Postgres. Further failures logged at DEBUG for {}s.",
                    cache.getName(), operation, key, e.toString(), WARN_INTERVAL_MS / 1000);
        } else {
            log.debug("Cache '{}' {} failed for key {}: {}", cache.getName(), operation, key, e.toString());
        }
    }
}
