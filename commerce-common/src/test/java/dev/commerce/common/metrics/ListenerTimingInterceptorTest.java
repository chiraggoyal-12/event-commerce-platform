package dev.commerce.common.metrics;

import io.micrometer.core.instrument.Timer;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.listener.KafkaBackoffException;
import org.springframework.kafka.listener.ListenerExecutionFailedException;

import static org.assertj.core.api.Assertions.assertThat;

class ListenerTimingInterceptorTest {

    // A Prometheus registry, because that's where the histogram buckets the dashboard queries come from.
    private final PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    private final ListenerTimingInterceptor interceptor = new ListenerTimingInterceptor(registry);
    private final ConsumerRecord<Object, Object> record = new ConsumerRecord<>("payment.requested", 0, 7L, "key", "value");

    @Test
    void timesSuccessfulProcessingPerTopic() {
        interceptor.intercept(record, null);
        interceptor.success(record, null);

        assertThat(timer("success").count()).isEqualTo(1);
        assertThat(registry.scrape())
                .as("published as histogram buckets, so Prometheus can compute P95/P99 per listener")
                .contains("commerce_kafka_consumer_processing_seconds_bucket{")
                .contains("topic=\"payment.requested\"");
    }

    @Test
    void timesFailedProcessing() {
        interceptor.intercept(record, null);
        interceptor.failure(record, new ListenerExecutionFailedException("listener failed",
                new IllegalStateException("gateway timed out")), null);

        assertThat(timer("failure").count()).isEqualTo(1);
    }

    /** A retry-topic record that isn't due yet never reached the listener; it must not count as an attempt. */
    @Test
    void ignoresRetryTopicBackoffPauses() {
        interceptor.intercept(record, null);
        interceptor.failure(record, new ListenerExecutionFailedException("not due",
                new KafkaBackoffException("partition paused", new TopicPartition("payment.requested-payment-service-retry-0", 0),
                        "listener-id", System.currentTimeMillis() + 1000)), null);

        assertThat(registry.find(ListenerTimingInterceptor.METRIC).timers()).isEmpty();
    }

    private Timer timer(String outcome) {
        return registry.get(ListenerTimingInterceptor.METRIC).tag("topic", "payment.requested").tag("outcome", outcome).timer();
    }
}
