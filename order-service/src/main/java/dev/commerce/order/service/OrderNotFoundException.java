package dev.commerce.order.service;

import dev.commerce.common.messaging.NonRetryableEventException;

import java.util.UUID;

/**
 * Non-retryable: an order is committed before its OrderCreated is published, so a saga reply for an
 * unknown order can never become valid by waiting.
 */
public class OrderNotFoundException extends NonRetryableEventException {

    public OrderNotFoundException(UUID orderId) {
        super("Order " + orderId + " not found");
    }
}
