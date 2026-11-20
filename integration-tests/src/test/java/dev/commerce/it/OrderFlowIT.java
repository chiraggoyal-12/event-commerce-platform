package dev.commerce.it;

import dev.commerce.events.Topics;
import dev.commerce.it.CommercePlatform.PublishedEvent;
import dev.commerce.it.CommercePlatform.StockLevel;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * End-to-end saga tests against the real services, real Kafka and real Postgres (Testcontainers).
 * Each test drives the public REST API, waits for the saga to settle, then checks the final state in
 * every service's own database <em>and</em> the exact sequence of events published to Kafka.
 */
class OrderFlowIT {

    /** The first order can wait on consumer-group assignment right after startup. */
    private static final Duration SAGA_TIMEOUT = Duration.ofSeconds(90);

    private static CommercePlatform platform;

    @BeforeAll
    static void startPlatform() {
        platform = CommercePlatform.start();
    }

    @AfterAll
    static void stopPlatform() {
        if (platform != null) {
            platform.close();
        }
    }

    @Test
    void happyPath_orderIsReservedPaidAndConfirmed() {
        StockLevel stockBefore = platform.stock("SKU-001");
        long completedBefore = endToEndTimerCount("confirmed");

        UUID orderId = platform.placeOrder("SKU-001", 2);

        await().atMost(SAGA_TIMEOUT).untilAsserted(() -> assertThat(platform.orderStatus(orderId)).isEqualTo("CONFIRMED"));
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(platform.reservationStatus(orderId)).isEqualTo("COMMITTED");
            assertThat(platform.notificationTypes(orderId)).containsExactly("OrderConfirmed");
        });

        // order-service: confirmed and priced by inventory (SKU-001 costs 89.99)
        Map<String, Object> order = platform.orderRow(orderId);
        assertThat(order.get("total_amount")).asString().isEqualTo("179.98");
        assertThat(order.get("failure_reason")).isNull();
        assertThat(platform.unitPrices(orderId)).singleElement().asString().isEqualTo("89.99");
        // inventory-service: 2 units sold (available down by 2, nothing left reserved)
        StockLevel stockAfter = platform.stock("SKU-001");
        assertThat(stockAfter.available()).isEqualTo(stockBefore.available() - 2);
        assertThat(stockAfter.reserved()).isEqualTo(stockBefore.reserved());
        // payment-service: exactly one successful charge for the order total
        assertThat(platform.payments(orderId)).singleElement().satisfies(payment -> {
            assertThat(payment.get("status")).isEqualTo("SUCCEEDED");
            assertThat(payment.get("amount")).asString().isEqualTo("179.98");
        });

        // Kafka: the saga's events, in causal order, each exactly once
        List<PublishedEvent> events = platform.eventsFor(orderId, 5);
        assertThat(events).extracting(PublishedEvent::topic).containsExactly(
                Topics.ORDER_CREATED, Topics.STOCK_RESERVED, Topics.PAYMENT_REQUESTED,
                Topics.PAYMENT_SUCCEEDED, Topics.ORDER_CONFIRMED);
        assertThat(events).extracting(PublishedEvent::type).containsExactly(
                "dev.commerce.events.OrderCreated", "dev.commerce.events.StockReserved",
                "dev.commerce.events.PaymentRequested", "dev.commerce.events.PaymentSucceeded",
                "dev.commerce.events.OrderConfirmed");
        assertThat(events).extracting(PublishedEvent::eventId).doesNotHaveDuplicates();

        // Every consumer recorded its claim in processed_events, and the saga latency was measured once.
        assertThat(platform.processedEvents(platform.inventory)).isPositive();
        assertThat(endToEndTimerCount("confirmed")).isEqualTo(completedBefore + 1);
    }

    @Test
    void paymentFailure_releasesTheReservedStockAndCancelsTheOrder() {
        platform.setPaymentMode("FAILURE");
        try {
            StockLevel stockBefore = platform.stock("SKU-002");

            UUID orderId = platform.placeOrder("SKU-002", 1);

            await().atMost(SAGA_TIMEOUT).untilAsserted(() -> assertThat(platform.orderStatus(orderId)).isEqualTo("CANCELLED"));
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                assertThat(platform.reservationStatus(orderId)).isEqualTo("RELEASED");
                assertThat(platform.notificationTypes(orderId)).containsExactly("OrderCancelled");
            });

            assertThat(platform.orderRow(orderId).get("failure_reason")).asString().startsWith("Payment failed");
            // Compensation: the unit reserved in step 1 is back in available stock.
            assertThat(platform.stock("SKU-002")).isEqualTo(stockBefore);
            assertThat(platform.payments(orderId)).singleElement()
                    .satisfies(payment -> assertThat(payment.get("status")).isEqualTo("FAILED"));

            List<PublishedEvent> events = platform.eventsFor(orderId, 6);
            assertThat(events).hasSize(6);
            assertThat(events.subList(0, 4)).extracting(PublishedEvent::topic).containsExactly(
                    Topics.ORDER_CREATED, Topics.STOCK_RESERVED, Topics.PAYMENT_REQUESTED, Topics.PAYMENT_FAILED);
            // The compensation command and the cancellation are published by the same commit, on
            // different topics, to independent consumers, so there's no order between the two.
            assertThat(events.subList(4, 6)).extracting(PublishedEvent::topic)
                    .containsExactlyInAnyOrder(Topics.STOCK_RELEASE_REQUESTED, Topics.ORDER_CANCELLED);
            assertThat(events).extracting(PublishedEvent::eventId).doesNotHaveDuplicates();
        } finally {
            platform.setPaymentMode("SUCCESS");
        }
    }

    @Test
    void outOfStock_cancelsWithoutTouchingPaymentOrCompensation() {
        UUID orderId = platform.placeOrder("SKU-LIMITED", 999); // 2 units in stock

        await().atMost(SAGA_TIMEOUT).untilAsserted(() -> assertThat(platform.orderStatus(orderId)).isEqualTo("CANCELLED"));
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(platform.notificationTypes(orderId)).containsExactly("OrderCancelled"));

        assertThat(platform.orderRow(orderId).get("failure_reason")).asString().contains("insufficient stock for SKU-LIMITED");
        assertThat(platform.reservationStatus(orderId)).isEqualTo("NONE");
        assertThat(platform.payments(orderId)).isEmpty();
        assertThat(platform.eventsFor(orderId, 3)).extracting(PublishedEvent::topic).containsExactly(
                Topics.ORDER_CREATED, Topics.STOCK_RESERVATION_FAILED, Topics.ORDER_CANCELLED);
    }

    private static long endToEndTimerCount(String outcome) {
        Timer timer = platform.order.getBean(MeterRegistry.class).find("commerce.order.e2e").tag("outcome", outcome).timer();
        return timer == null ? 0 : timer.count();
    }
}
