package dev.commerce.events;

import java.time.Instant;
import java.util.UUID;

/**
 * Compensating command published by order-service (the saga orchestrator) when an order fails
 * after stock was already reserved. inventory-service releases the reservation.
 */
public record StockReleaseRequested(
        UUID eventId,
        UUID orderId,
        String reason,
        Instant occurredAt) implements DomainEvent {

    public static StockReleaseRequested of(UUID orderId, String reason) {
        return new StockReleaseRequested(Events.newId(), orderId, reason, Events.now());
    }
}
