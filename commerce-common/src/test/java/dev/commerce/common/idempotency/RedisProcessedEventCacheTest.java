package dev.commerce.common.idempotency;

import dev.commerce.common.idempotency.ProcessedEventCache.Lookup;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** The Redis wrapper must never throw and must namespace keys per service. */
class RedisProcessedEventCacheTest {

    private static final Duration TTL = Duration.ofMinutes(10);

    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    @SuppressWarnings("unchecked")
    private final ValueOperations<String, String> values = mock(ValueOperations.class);
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final RedisProcessedEventCache cache = new RedisProcessedEventCache(redis, "notification-service", TTL, meters);
    private final UUID eventId = UUID.randomUUID();

    /**
     * Inventory and notification both consume order.confirmed under the same consumer name. Without
     * the service in the key, inventory's marker would make notification skip the email.
     */
    @Test
    void keysAreNamespacedByService() {
        RedisProcessedEventCache inventory = new RedisProcessedEventCache(redis, "inventory-service", TTL, meters);

        assertThat(cache.key("order.confirmed", eventId))
                .isEqualTo("idem:notification-service:order.confirmed:" + eventId)
                .isNotEqualTo(inventory.key("order.confirmed", eventId));
    }

    @Test
    void lookupReportsHitsAndMisses() {
        when(redis.hasKey(cache.key("order.confirmed", eventId))).thenReturn(true);

        assertThat(cache.lookup("order.confirmed", eventId)).isEqualTo(Lookup.HIT);
        assertThat(cache.lookup("order.confirmed", UUID.randomUUID())).isEqualTo(Lookup.MISS);
        assertThat(count("hit")).isEqualTo(1);
        assertThat(count("miss")).isEqualTo(1);
    }

    @Test
    void redisFailureIsReportedAsErrorInsteadOfThrown() {
        when(redis.hasKey(anyString())).thenThrow(new RedisConnectionFailureException("redis is down"));

        assertThat(cache.lookup("order.confirmed", eventId)).isEqualTo(Lookup.ERROR);
        assertThat(count("error")).isEqualTo(1);
    }

    @Test
    void markerIsWrittenWithTheConfiguredTtl() {
        when(redis.opsForValue()).thenReturn(values);

        cache.markProcessed("order.confirmed", eventId);

        verify(values).set("idem:notification-service:order.confirmed:" + eventId, "1", TTL);
    }

    @Test
    void failedMarkerWriteIsSwallowed() {
        when(redis.opsForValue()).thenReturn(values);
        doThrow(new RedisConnectionFailureException("redis is down")).when(values).set(anyString(), anyString(), any(Duration.class));

        assertThatCode(() -> cache.markProcessed("order.confirmed", eventId)).doesNotThrowAnyException();
        assertThat(meters.get("commerce.idempotency.fastpath.write.errors").counter().count()).isEqualTo(1);
    }

    private double count(String result) {
        return meters.get("commerce.idempotency.fastpath").tag("result", result).counter().count();
    }
}
