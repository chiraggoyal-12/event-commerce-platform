package dev.commerce.notification.messaging;

import dev.commerce.common.idempotency.IdempotentConsumer;
import dev.commerce.common.messaging.CommerceRetryableTopic;
import dev.commerce.events.OrderCancelled;
import dev.commerce.events.OrderConfirmed;
import dev.commerce.events.Topics;
import dev.commerce.notification.service.NotificationService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** A re-delivered OrderConfirmed/OrderCancelled must never email the customer twice. */
@Component
public class NotificationEventListener {

    private final NotificationService notificationService;
    private final IdempotentConsumer idempotent;

    public NotificationEventListener(NotificationService notificationService, IdempotentConsumer idempotent) {
        this.notificationService = notificationService;
        this.idempotent = idempotent;
    }

    @CommerceRetryableTopic
    @KafkaListener(topics = Topics.ORDER_CONFIRMED)
    public void onOrderConfirmed(OrderConfirmed event) {
        idempotent.process(Topics.ORDER_CONFIRMED, event, () -> notificationService.onOrderConfirmed(event));
    }

    @CommerceRetryableTopic
    @KafkaListener(topics = Topics.ORDER_CANCELLED)
    public void onOrderCancelled(OrderCancelled event) {
        idempotent.process(Topics.ORDER_CANCELLED, event, () -> notificationService.onOrderCancelled(event));
    }
}
