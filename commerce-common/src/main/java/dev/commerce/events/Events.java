package dev.commerce.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

final class Events {

    static UUID newId() {
        return UUID.randomUUID();
    }

    static Instant now() {
        return Instant.now();
    }

    static BigDecimal requirePositive(BigDecimal amount) {
        if (amount == null || amount.signum() < 0) {
            throw new IllegalArgumentException("amount must be >= 0");
        }
        return amount;
    }

    private Events() {
    }
}
