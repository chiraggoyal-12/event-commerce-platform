package dev.commerce.payment.simulation;

import dev.commerce.common.messaging.NonRetryableEventException;
import dev.commerce.payment.simulation.PaymentGatewaySimulator.ChargeResult;
import dev.commerce.payment.simulation.PaymentGatewaySimulator.Settings;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.math.BigDecimal;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaymentGatewaySimulatorTest {

    private static final BigDecimal AMOUNT = new BigDecimal("42.00");

    private static PaymentGatewaySimulator simulator(SimulationMode mode, double failureRate, long timeoutMs) {
        return new PaymentGatewaySimulator(new PaymentSimulationProperties(mode, failureRate, 0, timeoutMs));
    }

    private static long declined(PaymentGatewaySimulator gateway, int charges) {
        return IntStream.range(0, charges)
                .mapToObj(i -> gateway.charge(AMOUNT))
                .filter(ChargeResult.Declined.class::isInstance)
                .count();
    }

    @Test
    void successApprovesEveryCharge() {
        assertThat(declined(simulator(SimulationMode.SUCCESS, 0.2, 1000), 500)).isZero();
    }

    @Test
    void failureDeclinesEveryChargeWithAReason() {
        PaymentGatewaySimulator gateway = simulator(SimulationMode.FAILURE, 0.2, 1000);

        assertThat(gateway.charge(AMOUNT)).isInstanceOfSatisfying(ChargeResult.Declined.class,
                d -> assertThat(d.reason()).contains("declined"));
        assertThat(declined(gateway, 500)).isEqualTo(500);
    }

    @ParameterizedTest(name = "RANDOM with failureRate {0} declines {1} of 1000")
    @CsvSource({"0.0, 0", "1.0, 1000"})
    void randomIsDeterministicAtTheExtremes(double failureRate, long expectedDeclines) {
        assertThat(declined(simulator(SimulationMode.RANDOM, failureRate, 1000), 1000)).isEqualTo(expectedDeclines);
    }

    @Test
    void randomDeclinesTheConfiguredShare() {
        // 20,000 trials at p = 0.2: standard deviation ~0.003, so +/-0.02 is ~7 sigma (no flakiness).
        double share = declined(simulator(SimulationMode.RANDOM, 0.2, 1000), 20_000) / 20_000.0;

        assertThat(share).isBetween(0.18, 0.22);
    }

    @Test
    void timeoutHangsForTheConfiguredTimeoutThenThrows() {
        PaymentGatewaySimulator gateway = simulator(SimulationMode.TIMEOUT, 0.2, 50);
        long start = System.nanoTime();

        assertThatThrownBy(() -> gateway.charge(AMOUNT))
                .isInstanceOf(PaymentGatewayTimeoutException.class)
                .hasMessageContaining("timed out after 50ms");
        assertThat((System.nanoTime() - start) / 1_000_000).isGreaterThanOrEqualTo(50);
    }

    /** A timeout is transient: it must go through the retry topics, unlike business rejections. */
    @Test
    void timeoutIsRetryable() {
        assertThat(new PaymentGatewayTimeoutException("slow")).isNotInstanceOf(NonRetryableEventException.class);
    }

    @Test
    void runtimeUpdateChangesOnlyTheGivenFieldsAndClampsThem() {
        PaymentGatewaySimulator gateway = simulator(SimulationMode.SUCCESS, 0.2, 1000);

        Settings clamped = gateway.update(SimulationMode.RANDOM, 1.7, -5L);
        assertThat(clamped.mode()).isEqualTo(SimulationMode.RANDOM);
        assertThat(clamped.failureRate()).isEqualTo(1.0);
        assertThat(clamped.latencyMs()).isZero();
        assertThat(clamped.timeoutMs()).isEqualTo(1000);

        Settings unchanged = gateway.update(null, null, null);
        assertThat(unchanged).isEqualTo(clamped);
        assertThat(gateway.settings()).isEqualTo(clamped);
    }

    @Test
    void propertiesFallBackToSafeDefaults() {
        PaymentSimulationProperties props = new PaymentSimulationProperties(null, 0.2, 20, 0);

        assertThat(props.mode()).isEqualTo(SimulationMode.SUCCESS);
        assertThat(props.timeoutMs()).isEqualTo(2000);
    }

    @Test
    void propertiesRejectAnImpossibleFailureRate() {
        assertThatThrownBy(() -> new PaymentSimulationProperties(SimulationMode.RANDOM, 1.5, 0, 1000))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
