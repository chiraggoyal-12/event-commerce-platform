package dev.commerce.events;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Published by order-service when an order is accepted. Starts the saga. */
public record OrderCreated(
        UUID eventId,
        UUID orderId,
        String customerEmail,
        List<Line> items,
        Instant occurredAt) implements DomainEvent {

    public record Line(String sku, int quantity) {
    }

    public static OrderCreated of(UUID orderId, String customerEmail, List<Line> items) {
        return new OrderCreated(Events.newId(), orderId, customerEmail, List.copyOf(items), Events.now());
    }
}
