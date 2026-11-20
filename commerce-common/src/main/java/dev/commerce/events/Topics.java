package dev.commerce.events;

import java.util.List;

/**
 * Kafka topic names. One topic per event type keeps consumers simple (one payload type per topic)
 * and gives each consumer its own retry/DLQ topics.
 */
public final class Topics {

    public static final String ORDER_CREATED = "order.created";
    public static final String STOCK_RESERVED = "stock.reserved";
    public static final String STOCK_RESERVATION_FAILED = "stock.reservation-failed";
    public static final String STOCK_RELEASE_REQUESTED = "stock.release-requested";
    public static final String PAYMENT_REQUESTED = "payment.requested";
    public static final String PAYMENT_SUCCEEDED = "payment.succeeded";
    public static final String PAYMENT_FAILED = "payment.failed";
    public static final String ORDER_CONFIRMED = "order.confirmed";
    public static final String ORDER_CANCELLED = "order.cancelled";

    public static final List<String> ALL = List.of(
            ORDER_CREATED,
            STOCK_RESERVED,
            STOCK_RESERVATION_FAILED,
            STOCK_RELEASE_REQUESTED,
            PAYMENT_REQUESTED,
            PAYMENT_SUCCEEDED,
            PAYMENT_FAILED,
            ORDER_CONFIRMED,
            ORDER_CANCELLED);

    private Topics() {
    }
}
