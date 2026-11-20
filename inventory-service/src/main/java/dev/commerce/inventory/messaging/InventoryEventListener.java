package dev.commerce.inventory.messaging;

import dev.commerce.common.idempotency.IdempotentConsumer;
import dev.commerce.common.messaging.CommerceRetryableTopic;
import dev.commerce.events.OrderConfirmed;
import dev.commerce.events.OrderCreated;
import dev.commerce.events.StockReleaseRequested;
import dev.commerce.events.Topics;
import dev.commerce.inventory.service.ReservationService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Each handler runs at most once per eventId: the dedup row and the stock/reservation change commit
 * in one transaction. The per-order checks inside ReservationService (one reservation per order,
 * status guards) remain as a second line of defence.
 */
@Component
public class InventoryEventListener {

    private final ReservationService reservations;
    private final IdempotentConsumer idempotent;

    public InventoryEventListener(ReservationService reservations, IdempotentConsumer idempotent) {
        this.reservations = reservations;
        this.idempotent = idempotent;
    }

    @CommerceRetryableTopic
    @KafkaListener(topics = Topics.ORDER_CREATED)
    public void onOrderCreated(OrderCreated event) {
        idempotent.process(Topics.ORDER_CREATED, event, () -> reservations.reserve(event));
    }

    @CommerceRetryableTopic
    @KafkaListener(topics = Topics.STOCK_RELEASE_REQUESTED)
    public void onStockReleaseRequested(StockReleaseRequested event) {
        idempotent.process(Topics.STOCK_RELEASE_REQUESTED, event, () -> reservations.release(event));
    }

    @CommerceRetryableTopic
    @KafkaListener(topics = Topics.ORDER_CONFIRMED)
    public void onOrderConfirmed(OrderConfirmed event) {
        idempotent.process(Topics.ORDER_CONFIRMED, event, () -> reservations.commit(event));
    }
}
