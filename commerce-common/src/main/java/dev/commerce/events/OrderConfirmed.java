package dev.commerce.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Terminal success event of the saga. Consumed by inventory (commit reservation) and notification. */
public record OrderConfirmed(
        UUID eventId,
        UUID orderId,
        String customerEmail,
        BigDecimal totalAmount,
        Instant orderCreatedAt,
        Instant occurredAt) implements DomainEvent {

    public static OrderConfirmed of(UUID orderId, String customerEmail, BigDecimal total, Instant orderCreatedAt) {
        return new OrderConfirmed(Events.newId(), orderId, customerEmail, total, orderCreatedAt, Events.now());
    }
}
