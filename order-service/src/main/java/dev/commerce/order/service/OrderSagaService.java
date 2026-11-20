package dev.commerce.order.service;

import dev.commerce.common.messaging.EventPublisher;
import dev.commerce.events.OrderCancelled;
import dev.commerce.events.OrderConfirmed;
import dev.commerce.events.PaymentFailed;
import dev.commerce.events.PaymentRequested;
import dev.commerce.events.PaymentSucceeded;
import dev.commerce.events.StockReleaseRequested;
import dev.commerce.events.StockReservationFailed;
import dev.commerce.events.StockReserved;
import dev.commerce.events.Topics;
import dev.commerce.order.domain.Order;
import dev.commerce.order.domain.OrderRepository;
import dev.commerce.order.metrics.OrderMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Orchestration-style saga. order-service owns the order state machine and decides the next step
 * (including compensation) for every reply it receives. Each handler is one local ACID transaction:
 * the state transition and the outgoing event commit or roll back together.
 */
@Service
public class OrderSagaService {

    private static final Logger log = LoggerFactory.getLogger(OrderSagaService.class);

    private final OrderRepository orders;
    private final EventPublisher events;
    private final OrderMetrics metrics;

    public OrderSagaService(OrderRepository orders, EventPublisher events, OrderMetrics metrics) {
        this.orders = orders;
        this.events = events;
        this.metrics = metrics;
    }

    /** Step 2: stock is held -> ask for payment. */
    @Transactional
    public void onStockReserved(StockReserved event) {
        Order order = load(event.orderId());
        Map<String, BigDecimal> prices = event.lines().stream()
                .collect(Collectors.toMap(StockReserved.PricedLine::sku, StockReserved.PricedLine::unitPrice));
        order.markPaymentPending(prices, event.totalAmount());
        events.publish(Topics.PAYMENT_REQUESTED,
                PaymentRequested.of(order.getId(), order.getTotalAmount(), order.getCustomerEmail()));
        log.info("Order {} -> PAYMENT_PENDING (total {})", order.getId(), order.getTotalAmount());
    }

    /** Nothing was reserved, so there is nothing to compensate: just cancel. */
    @Transactional
    public void onStockReservationFailed(StockReservationFailed event) {
        Order order = load(event.orderId());
        order.cancel("Stock reservation failed: " + event.reason());
        events.publish(Topics.ORDER_CANCELLED, OrderCancelled.of(
                order.getId(), order.getCustomerEmail(), order.getFailureReason(), order.getCreatedAt()));
        metrics.recordCompletionAfterCommit(order, "cancelled", "out_of_stock");
        log.info("Order {} -> CANCELLED ({})", order.getId(), order.getFailureReason());
    }

    /** Step 3 (happy path end): payment captured -> confirm. */
    @Transactional
    public void onPaymentSucceeded(PaymentSucceeded event) {
        Order order = load(event.orderId());
        order.confirm();
        events.publish(Topics.ORDER_CONFIRMED, OrderConfirmed.of(
                order.getId(), order.getCustomerEmail(), order.getTotalAmount(), order.getCreatedAt()));
        metrics.recordCompletionAfterCommit(order, "confirmed", "none");
        log.info("Order {} -> CONFIRMED", order.getId());
    }

    /**
     * Compensation path: stock was reserved in step 1 but payment failed, so the saga must undo the
     * reservation. We emit an explicit StockReleaseRequested command (rather than hoping inventory
     * infers it from OrderCancelled) so the compensating action is visible and auditable.
     */
    @Transactional
    public void onPaymentFailed(PaymentFailed event) {
        Order order = load(event.orderId());
        order.cancel("Payment failed: " + event.reason());
        events.publish(Topics.STOCK_RELEASE_REQUESTED, StockReleaseRequested.of(order.getId(), order.getFailureReason()));
        events.publish(Topics.ORDER_CANCELLED, OrderCancelled.of(
                order.getId(), order.getCustomerEmail(), order.getFailureReason(), order.getCreatedAt()));
        metrics.recordCompletionAfterCommit(order, "cancelled", "payment_failed");
        log.info("Order {} -> CANCELLED, compensating stock release requested", order.getId());
    }

    private Order load(UUID orderId) {
        return orders.findById(orderId).orElseThrow(() -> new OrderNotFoundException(orderId));
    }
}
