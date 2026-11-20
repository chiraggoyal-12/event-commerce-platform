package dev.commerce.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record PaymentSucceeded(
        UUID eventId,
        UUID orderId,
        UUID paymentId,
        BigDecimal amount,
        Instant occurredAt) implements DomainEvent {

    public static PaymentSucceeded of(UUID orderId, UUID paymentId, BigDecimal amount) {
        return new PaymentSucceeded(Events.newId(), orderId, paymentId, amount, Events.now());
    }
}
