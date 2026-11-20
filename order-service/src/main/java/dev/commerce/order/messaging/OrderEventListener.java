package dev.commerce.order.messaging;

import dev.commerce.common.idempotency.IdempotentConsumer;
import dev.commerce.common.messaging.CommerceRetryableTopic;
import dev.commerce.events.PaymentFailed;
import dev.commerce.events.PaymentSucceeded;
import dev.commerce.events.StockReservationFailed;
import dev.commerce.events.StockReserved;
import dev.commerce.events.Topics;
import dev.commerce.order.service.OrderSagaService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Thin Kafka adapter: deserialized event in, saga step out.
 * Each handler runs at most once per eventId (dedup + saga step commit together), is retried with
 * backoff on transient failures, and dead-lettered to {@code <topic>-order-service-dlt} otherwise.
 */
@Component
public class OrderEventListener {

    private final OrderSagaService saga;
    private final IdempotentConsumer idempotent;

    public OrderEventListener(OrderSagaService saga, IdempotentConsumer idempotent) {
        this.saga = saga;
        this.idempotent = idempotent;
    }

    @CommerceRetryableTopic
    @KafkaListener(topics = Topics.STOCK_RESERVED)
    public void onStockReserved(StockReserved event) {
        idempotent.process(Topics.STOCK_RESERVED, event, () -> saga.onStockReserved(event));
    }

    @CommerceRetryableTopic
    @KafkaListener(topics = Topics.STOCK_RESERVATION_FAILED)
    public void onStockReservationFailed(StockReservationFailed event) {
        idempotent.process(Topics.STOCK_RESERVATION_FAILED, event, () -> saga.onStockReservationFailed(event));
    }

    @CommerceRetryableTopic
    @KafkaListener(topics = Topics.PAYMENT_SUCCEEDED)
    public void onPaymentSucceeded(PaymentSucceeded event) {
        idempotent.process(Topics.PAYMENT_SUCCEEDED, event, () -> saga.onPaymentSucceeded(event));
    }

    @CommerceRetryableTopic
    @KafkaListener(topics = Topics.PAYMENT_FAILED)
    public void onPaymentFailed(PaymentFailed event) {
        idempotent.process(Topics.PAYMENT_FAILED, event, () -> saga.onPaymentFailed(event));
    }
}
