package dev.commerce.payment.simulation;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Initial simulator settings, e.g. {@code PAYMENT_SIMULATION_MODE=RANDOM PAYMENT_SIMULATION_FAILURE_RATE=0.2}.
 * They can be changed at runtime through {@code PUT /api/payments/simulation}.
 */
@ConfigurationProperties(prefix = "payment.simulation")
public record PaymentSimulationProperties(
        SimulationMode mode,
        double failureRate,
        long latencyMs,
        long timeoutMs) {

    public PaymentSimulationProperties {
        if (mode == null) {
            mode = SimulationMode.SUCCESS;
        }
        if (failureRate < 0 || failureRate > 1) {
            throw new IllegalArgumentException("failureRate must be within [0,1]");
        }
        if (timeoutMs <= 0) {
            timeoutMs = 2000;
        }
    }
}
