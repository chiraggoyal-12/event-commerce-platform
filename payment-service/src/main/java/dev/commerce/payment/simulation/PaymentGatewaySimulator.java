package dev.commerce.payment.simulation;

import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicReference;

/** Stand-in for an external card processor. Behaviour is switchable at runtime. */
@Component
public class PaymentGatewaySimulator {

    public sealed interface ChargeResult {
        record Approved() implements ChargeResult {
        }

        record Declined(String reason) implements ChargeResult {
        }
    }

    public record Settings(SimulationMode mode, double failureRate, long latencyMs, long timeoutMs) {
    }

    private final AtomicReference<Settings> settings;

    public PaymentGatewaySimulator(PaymentSimulationProperties props) {
        this.settings = new AtomicReference<>(
                new Settings(props.mode(), props.failureRate(), props.latencyMs(), props.timeoutMs()));
    }

    public Settings settings() {
        return settings.get();
    }

    public Settings update(SimulationMode mode, Double failureRate, Long latencyMs) {
        return settings.updateAndGet(s -> new Settings(
                mode != null ? mode : s.mode(),
                failureRate != null ? clamp(failureRate) : s.failureRate(),
                latencyMs != null ? Math.max(0, latencyMs) : s.latencyMs(),
                s.timeoutMs()));
    }

    /**
     * @throws PaymentGatewayTimeoutException in TIMEOUT mode, after blocking for {@code timeoutMs}
     */
    public ChargeResult charge(BigDecimal amount) {
        Settings s = settings.get();
        sleep(s.latencyMs());
        return switch (s.mode()) {
            case SUCCESS -> new ChargeResult.Approved();
            case FAILURE -> new ChargeResult.Declined("card declined (simulated)");
            case RANDOM -> ThreadLocalRandom.current().nextDouble() < s.failureRate()
                    ? new ChargeResult.Declined("card declined (simulated, random)")
                    : new ChargeResult.Approved();
            case TIMEOUT -> {
                sleep(s.timeoutMs());
                throw new PaymentGatewayTimeoutException("payment gateway timed out after " + s.timeoutMs() + "ms (simulated)");
            }
        };
    }

    private static double clamp(double rate) {
        return Math.min(1.0, Math.max(0.0, rate));
    }

    private static void sleep(long ms) {
        if (ms <= 0) {
            return;
        }
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
