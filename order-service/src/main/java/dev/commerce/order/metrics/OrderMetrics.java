package dev.commerce.order.metrics;

import dev.commerce.order.domain.Order;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Duration;
import java.time.Instant;

/**
 * Business latency metrics, published as histograms so Prometheus/Grafana can compute P95/P99:
 * <ul>
 *   <li>{@code commerce.order.creation{outcome}}: synchronous part of placing an order (persist in
 *       CREATED, commit, hand OrderCreated to the Kafka producer), i.e. what the caller waits for.</li>
 *   <li>{@code commerce.order.e2e{outcome, reason}}: the whole saga, from order creation (the
 *       OrderCreated event) to the committed terminal transition that publishes OrderConfirmed or
 *       OrderCancelled. Both timestamps come from order-service's own clock, so no cross-service
 *       clock skew is involved.</li>
 * </ul>
 */
@Component
public class OrderMetrics {

    private final MeterRegistry registry;

    public OrderMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    public Timer.Sample startCreation() {
        return Timer.start(registry);
    }

    public void stopCreation(Timer.Sample sample, String outcome) {
        sample.stop(Timer.builder("commerce.order.creation")
                .description("Order creation latency: persist in CREATED, commit, publish OrderCreated")
                .tag("outcome", outcome)
                .publishPercentileHistogram()
                .minimumExpectedValue(Duration.ofMillis(1))
                .maximumExpectedValue(Duration.ofSeconds(10))
                .register(registry));
    }

    /**
     * Records creation-to-terminal latency once the terminal transition has <b>committed</b>, so a
     * rolled-back attempt (later retried) is never counted. Duplicate events never get here: the
     * idempotency guard skips them before the saga runs.
     *
     * @param outcome {@code confirmed} or {@code cancelled}
     * @param reason  {@code none}, {@code out_of_stock} or {@code payment_failed}
     */
    public void recordCompletionAfterCommit(Order order, String outcome, String reason) {
        Instant createdAt = order.getCreatedAt();
        Runnable record = () -> Timer.builder("commerce.order.e2e")
                .description("End-to-end saga latency: order created -> OrderConfirmed/OrderCancelled committed")
                .tag("outcome", outcome)
                .tag("reason", reason)
                .publishPercentileHistogram()
                .minimumExpectedValue(Duration.ofMillis(10))
                .maximumExpectedValue(Duration.ofSeconds(60))
                .register(registry)
                .record(Duration.between(createdAt, Instant.now()));
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    record.run();
                }
            });
        } else {
            record.run();
        }
    }
}
