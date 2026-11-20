package dev.commerce.common.metrics;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.listener.KafkaBackoffException;
import org.springframework.kafka.listener.RecordInterceptor;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * Times every Kafka listener invocation in the service:
 * {@code commerce.kafka.consumer.processing{topic, outcome=success|failure}}, published as a
 * histogram so Prometheus can compute P95/P99 per listener.
 * <p>
 * The interceptor is registered on the shared listener container factory, so it covers every
 * {@code @KafkaListener} plus its retry and DLT containers, without touching listener code. The
 * {@code topic} tag identifies the listener: each service has exactly one listener per topic, and
 * retry/DLT traffic shows up under its own topic name (e.g. {@code payment.requested-payment-service-retry-0}).
 * <p>
 * The measured time covers the whole handler: idempotency check, business logic, DB commit and
 * handing outgoing events to the producer. Records that a retry topic receives before they are due
 * are not counted: the listener never ran for those, the container just paused the partition.
 */
public class ListenerTimingInterceptor implements RecordInterceptor<Object, Object> {

    public static final String METRIC = "commerce.kafka.consumer.processing";

    private final MeterRegistry registry;
    private final ThreadLocal<Long> startNanos = new ThreadLocal<>();

    public ListenerTimingInterceptor(MeterRegistry registry) {
        this.registry = registry;
    }

    @Override
    public ConsumerRecord<Object, Object> intercept(ConsumerRecord<Object, Object> record,
                                                    Consumer<Object, Object> consumer) {
        startNanos.set(System.nanoTime());
        return record;
    }

    @Override
    public void success(ConsumerRecord<Object, Object> record, Consumer<Object, Object> consumer) {
        stop(record, "success");
    }

    @Override
    public void failure(ConsumerRecord<Object, Object> record, Exception exception, Consumer<Object, Object> consumer) {
        if (isBackoff(exception)) {
            startNanos.remove();
            return;
        }
        stop(record, "failure");
    }

    private void stop(ConsumerRecord<?, ?> record, String outcome) {
        Long start = startNanos.get();
        startNanos.remove();
        if (start == null) {
            return;
        }
        Timer.builder(METRIC)
                .description("Kafka listener processing time per topic (dedup + business logic + commit)")
                .tag("topic", record.topic())
                .tag("outcome", outcome)
                .publishPercentileHistogram()
                .minimumExpectedValue(Duration.ofMillis(1))
                .maximumExpectedValue(Duration.ofSeconds(30))
                .register(registry)
                .record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
    }

    /** A retry-topic record that isn't due yet: the container pauses instead of invoking the listener. */
    private static boolean isBackoff(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause() == c ? null : c.getCause()) {
            if (c instanceof KafkaBackoffException) {
                return true;
            }
        }
        return false;
    }
}
