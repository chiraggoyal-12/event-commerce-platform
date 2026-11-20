package dev.commerce.inventory.cache;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.commerce.inventory.service.ProductSnapshot;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.cache.RedisCacheManagerBuilderCustomizer;
import org.springframework.cache.annotation.CachingConfigurer;
import org.springframework.cache.annotation.EnableCaching;
import org.springframework.cache.interceptor.CacheErrorHandler;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.cache.RedisCacheConfiguration;
import org.springframework.data.redis.serializer.Jackson2JsonRedisSerializer;
import org.springframework.data.redis.serializer.RedisSerializationContext;

import java.time.Duration;

/**
 * Stock-lookup cache (cache-aside, Redis).
 * <ul>
 *   <li><b>What:</b> {@code GET /api/products/{sku}} only, one entry per SKU, key
 *       {@code cache:inventory-service:products::<sku>}, value = {@link ProductSnapshot} as JSON.</li>
 *   <li><b>Freshness:</b> every write that changes a SKU's stock evicts that SKU after commit
 *       ({@link ProductCacheInvalidator}). The TTL (default 60s) is the safety net that bounds
 *       staleness if an eviction is ever missed (Redis blip, read/evict race).</li>
 *   <li><b>Never used for decisions:</b> reservations read locked rows in Postgres, so a stale cache
 *       entry can mislead a reader for at most one TTL but can never oversell stock.</li>
 *   <li><b>Fail open:</b> if Redis is down, reads fall through to Postgres
 *       ({@link FailOpenCacheErrorHandler}).</li>
 * </ul>
 * The catalog list ({@code GET /api/products}) is deliberately not cached: every reservation changes
 * some SKU in it, so under order traffic its hit rate would be close to zero while every write would
 * pay an extra invalidation.
 */
@Configuration(proxyBeanMethods = false)
@EnableCaching
public class CacheConfig implements CachingConfigurer {

    public static final String PRODUCTS = "products";

    @Bean
    RedisCacheManagerBuilderCustomizer productCacheConfiguration(ObjectMapper objectMapper,
                                                                 @Value("${commerce.cache.products.ttl:60s}") Duration ttl,
                                                                 @Value("${spring.application.name}") String serviceName) {
        RedisCacheConfiguration products = RedisCacheConfiguration.defaultCacheConfig()
                .entryTtl(ttl)
                .disableCachingNullValues()
                .computePrefixWith(cacheName -> "cache:" + serviceName + ":" + cacheName + "::")
                .serializeValuesWith(RedisSerializationContext.SerializationPair.fromSerializer(
                        new Jackson2JsonRedisSerializer<>(objectMapper, ProductSnapshot.class)));
        return builder -> builder.withCacheConfiguration(PRODUCTS, products);
    }

    @Override
    public CacheErrorHandler errorHandler() {
        return new FailOpenCacheErrorHandler();
    }
}
