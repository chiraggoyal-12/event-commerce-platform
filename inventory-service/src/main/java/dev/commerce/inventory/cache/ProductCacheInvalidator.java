package dev.commerce.inventory.cache;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cache.Cache;
import org.springframework.cache.CacheManager;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.Collection;
import java.util.List;

/**
 * Evicts stock-lookup cache entries for SKUs whose stock changed. Every writer (reserve, release,
 * commit, restock, upsert) calls this.
 * <p>
 * Eviction runs <b>after commit</b>. Evicting before commit would let a concurrent reader repopulate
 * the entry with the pre-commit stock, which would then stay stale until the TTL expired. Eviction
 * failures (Redis down) are swallowed and counted: the write already committed, and the TTL bounds
 * how long the old entry can survive.
 */
@Component
public class ProductCacheInvalidator {

    private static final Logger log = LoggerFactory.getLogger(ProductCacheInvalidator.class);

    private final CacheManager cacheManager;

    public ProductCacheInvalidator(CacheManager cacheManager) {
        this.cacheManager = cacheManager;
    }

    public void evictAfterCommit(Collection<String> skus) {
        List<String> keys = List.copyOf(skus);
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    evictNow(keys);
                }
            });
        } else {
            evictNow(keys);
        }
    }

    private void evictNow(List<String> skus) {
        Cache cache = cacheManager.getCache(CacheConfig.PRODUCTS);
        if (cache == null) {
            return;
        }
        for (String sku : skus) {
            try {
                cache.evict(sku);
                log.debug("Evicted products cache entry for {}", sku);
            } catch (RuntimeException e) {
                FailOpenCacheErrorHandler.count(CacheConfig.PRODUCTS, "evict");
                log.warn("Could not evict products cache entry for {} ({}); it expires within the TTL", sku, e.toString());
            }
        }
    }
}
