package dev.commerce.events;

import java.time.Instant;
import java.util.UUID;

/** Terminal failure event of the saga. */
public record OrderCancelled(
        UUID eventId,
        UUID orderId,
        String customerEmail,
        String reason,
        Instant orderCreatedAt,
        Instant occurredAt) implements DomainEvent {

    public static OrderCancelled of(UUID orderId, String customerEmail, String reason, Instant orderCreatedAt) {
        return new OrderCancelled(Events.newId(), orderId, customerEmail, reason, orderCreatedAt, Events.now());
    }
}
