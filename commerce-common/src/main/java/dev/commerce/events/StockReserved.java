package dev.commerce.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Published by inventory-service once all lines of an order are reserved. Inventory owns the
 * catalog, so it also prices the order (order-service never calls inventory synchronously).
 */
public record StockReserved(
        UUID eventId,
        UUID orderId,
        UUID reservationId,
        List<PricedLine> lines,
        BigDecimal totalAmount,
        Instant occurredAt) implements DomainEvent {

    public record PricedLine(String sku, int quantity, BigDecimal unitPrice) {
    }

    public static StockReserved of(UUID orderId, UUID reservationId, List<PricedLine> lines, BigDecimal total) {
        return new StockReserved(Events.newId(), orderId, reservationId, List.copyOf(lines),
                Events.requirePositive(total), Events.now());
    }
}
