package dev.commerce.order.domain;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static dev.commerce.order.domain.OrderStatus.CANCELLED;
import static dev.commerce.order.domain.OrderStatus.CONFIRMED;
import static dev.commerce.order.domain.OrderStatus.CREATED;
import static dev.commerce.order.domain.OrderStatus.PAYMENT_PENDING;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/** The full transition matrix: the 4 saga transitions are allowed, the other 12 pairs are not. */
class OrderStatusTest {

    static Stream<Arguments> sagaTransitions() {
        return Stream.of(
                arguments(CREATED, PAYMENT_PENDING),   // StockReserved
                arguments(CREATED, CANCELLED),         // StockReservationFailed
                arguments(PAYMENT_PENDING, CONFIRMED), // PaymentSucceeded
                arguments(PAYMENT_PENDING, CANCELLED)  // PaymentFailed (+ compensation)
        );
    }

    /** Every other pair: self-transitions, skipping a step, going backwards, leaving a terminal state. */
    static Stream<Arguments> everyOtherTransition() {
        Set<List<Object>> allowed = sagaTransitions().map(a -> List.of(a.get())).collect(Collectors.toSet());
        return Arrays.stream(OrderStatus.values())
                .flatMap(from -> Arrays.stream(OrderStatus.values()).map(to -> List.<Object>of(from, to)))
                .filter(pair -> !allowed.contains(pair))
                .map(pair -> arguments(pair.get(0), pair.get(1)));
    }

    @ParameterizedTest(name = "{0} -> {1} is allowed")
    @MethodSource("sagaTransitions")
    void allowsTheSagaTransitions(OrderStatus from, OrderStatus to) {
        assertThat(from.canTransitionTo(to)).isTrue();
    }

    @ParameterizedTest(name = "{0} -> {1} is rejected")
    @MethodSource("everyOtherTransition")
    void rejectsEveryOtherTransition(OrderStatus from, OrderStatus to) {
        assertThat(from.canTransitionTo(to)).isFalse();
    }

    @Test
    void matrixCoversAllSixteenPairs() {
        assertThat(sagaTransitions().count() + everyOtherTransition().count()).isEqualTo(16);
    }

    @Test
    void onlyConfirmedAndCancelledAreTerminal() {
        assertThat(Arrays.stream(OrderStatus.values()).filter(OrderStatus::isTerminal))
                .containsExactlyInAnyOrder(CONFIRMED, CANCELLED);
    }
}
