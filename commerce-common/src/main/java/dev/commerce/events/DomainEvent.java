package dev.commerce.events;

import java.time.Instant;
import java.util.UUID;

/**
 * Marker for every event that travels over Kafka.
 * <p>
 * {@code eventId} is globally unique per emitted event and is what consumers dedupe on.
 * {@code orderId} is the saga correlation id and is also used as the Kafka message key, so all
 * events for one order land on the same partition and are consumed in order.
 */
public interface DomainEvent {

    UUID eventId();

    UUID orderId();

    Instant occurredAt();
}
