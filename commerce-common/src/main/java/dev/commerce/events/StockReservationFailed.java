package dev.commerce.events;

import java.time.Instant;
import java.util.UUID;

/** Published by inventory-service when an order cannot be reserved (unknown SKU / insufficient stock). */
public record StockReservationFailed(
        UUID eventId,
        UUID orderId,
        String reason,
        Instant occurredAt) implements DomainEvent {

    public static StockReservationFailed of(UUID orderId, String reason) {
        return new StockReservationFailed(Events.newId(), orderId, reason, Events.now());
    }
}
