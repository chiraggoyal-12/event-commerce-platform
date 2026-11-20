package dev.commerce.inventory.domain;

public enum ReservationStatus {
    /** Units are held against the order. */
    RESERVED,
    /** Compensated: units returned to available stock. */
    RELEASED,
    /** Order confirmed: units permanently deducted. */
    COMMITTED
}
