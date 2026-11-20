package dev.commerce.order.domain;

/**
 * Order lifecycle:
 * <pre>
 *   CREATED ──StockReserved──▶ PAYMENT_PENDING ──PaymentSucceeded──▶ CONFIRMED
 *      │                              │
 *      └─StockReservationFailed─┐     └─PaymentFailed─┐
 *                               ▼                     ▼
 *                           CANCELLED             CANCELLED (+ compensating stock release)
 * </pre>
 * CONFIRMED and CANCELLED are terminal.
 */
public enum OrderStatus {
    CREATED,
    PAYMENT_PENDING,
    CONFIRMED,
    CANCELLED;

    public boolean canTransitionTo(OrderStatus target) {
        return switch (this) {
            case CREATED -> target == PAYMENT_PENDING || target == CANCELLED;
            case PAYMENT_PENDING -> target == CONFIRMED || target == CANCELLED;
            case CONFIRMED, CANCELLED -> false;
        };
    }

    public boolean isTerminal() {
        return this == CONFIRMED || this == CANCELLED;
    }
}
