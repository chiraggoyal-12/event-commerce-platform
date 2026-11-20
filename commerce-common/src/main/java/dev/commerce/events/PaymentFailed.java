package dev.commerce.events;

import java.time.Instant;
import java.util.UUID;

public record PaymentFailed(
        UUID eventId,
        UUID orderId,
        UUID paymentId,
        String reason,
        Instant occurredAt) implements DomainEvent {

    public static PaymentFailed of(UUID orderId, UUID paymentId, String reason) {
        return new PaymentFailed(Events.newId(), orderId, paymentId, reason, Events.now());
    }
}
