package dev.commerce.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Published by order-service after stock is reserved. */
public record PaymentRequested(
        UUID eventId,
        UUID orderId,
        BigDecimal amount,
        String customerEmail,
        Instant occurredAt) implements DomainEvent {

    public static PaymentRequested of(UUID orderId, BigDecimal amount, String customerEmail) {
        return new PaymentRequested(Events.newId(), orderId, Events.requirePositive(amount), customerEmail, Events.now());
    }
}
