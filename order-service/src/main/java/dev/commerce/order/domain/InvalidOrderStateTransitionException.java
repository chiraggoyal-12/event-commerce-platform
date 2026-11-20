package dev.commerce.order.domain;

import dev.commerce.common.messaging.NonRetryableEventException;

import java.util.UUID;

/**
 * Raised when an event would move an order through an illegal transition (e.g. PaymentSucceeded for
 * an order that is already CANCELLED). Retrying can never make it legal, so it goes straight to the DLT.
 */
public class InvalidOrderStateTransitionException extends NonRetryableEventException {

    private final UUID orderId;
    private final OrderStatus from;
    private final OrderStatus to;

    public InvalidOrderStateTransitionException(UUID orderId, OrderStatus from, OrderStatus to) {
        super("Order %s cannot transition %s -> %s".formatted(orderId, from, to));
        this.orderId = orderId;
        this.from = from;
        this.to = to;
    }

    public UUID getOrderId() {
        return orderId;
    }

    public OrderStatus getFrom() {
        return from;
    }

    public OrderStatus getTo() {
        return to;
    }
}
