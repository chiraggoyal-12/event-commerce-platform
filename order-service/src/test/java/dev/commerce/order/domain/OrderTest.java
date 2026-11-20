package dev.commerce.order.domain;

import dev.commerce.common.messaging.NonRetryableEventException;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The Order aggregate drives every state change through the state machine. */
class OrderTest {

    private static final Map<String, BigDecimal> PRICES = Map.of("SKU-001", new BigDecimal("89.99"));
    private static final BigDecimal TOTAL = new BigDecimal("179.98");

    private static Order newOrder() {
        return Order.create("jane@example.com", Map.of("SKU-001", 2));
    }

    @Test
    void newOrderStartsInCreatedWithItsLines() {
        Order order = newOrder();

        assertThat(order.getStatus()).isEqualTo(OrderStatus.CREATED);
        assertThat(order.getId()).isNotNull();
        assertThat(order.getCreatedAt()).isNotNull();
        assertThat(order.getItems()).singleElement().satisfies(item -> {
            assertThat(item.getSku()).isEqualTo("SKU-001");
            assertThat(item.getQuantity()).isEqualTo(2);
            assertThat(item.getUnitPrice()).isNull(); // priced later by inventory
        });
    }

    @Test
    void happyPathPricesTheOrderThenConfirmsIt() {
        Order order = newOrder();

        order.markPaymentPending(PRICES, TOTAL);
        assertThat(order.getStatus()).isEqualTo(OrderStatus.PAYMENT_PENDING);
        assertThat(order.getTotalAmount()).isEqualByComparingTo("179.98");
        assertThat(order.getItems().get(0).getUnitPrice()).isEqualByComparingTo("89.99");

        order.confirm();
        assertThat(order.getStatus()).isEqualTo(OrderStatus.CONFIRMED);
        assertThat(order.getFailureReason()).isNull();
    }

    @Test
    void stockFailureCancelsStraightFromCreated() {
        Order order = newOrder();

        order.cancel("Stock reservation failed: insufficient stock for SKU-001");

        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLED);
        assertThat(order.getFailureReason()).contains("insufficient stock");
    }

    @Test
    void paymentFailureCancelsFromPaymentPending() {
        Order order = newOrder();
        order.markPaymentPending(PRICES, TOTAL);

        order.cancel("Payment failed: card declined");

        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLED);
        assertThat(order.getFailureReason()).isEqualTo("Payment failed: card declined");
    }

    /** The stage-3 dead-letter scenario: PaymentSucceeded arrives for an order that was already cancelled. */
    @Test
    void confirmingACancelledOrderIsRejectedAndLeavesItCancelled() {
        Order order = newOrder();
        order.cancel("Stock reservation failed");

        assertThatThrownBy(order::confirm)
                .isInstanceOf(InvalidOrderStateTransitionException.class)
                .hasMessageContaining("cannot transition CANCELLED -> CONFIRMED")
                .satisfies(e -> {
                    InvalidOrderStateTransitionException ex = (InvalidOrderStateTransitionException) e;
                    assertThat(ex.getOrderId()).isEqualTo(order.getId());
                    assertThat(ex.getFrom()).isEqualTo(OrderStatus.CANCELLED);
                    assertThat(ex.getTo()).isEqualTo(OrderStatus.CONFIRMED);
                });
        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLED);
    }

    @Test
    void cannotConfirmBeforeStockIsReserved() {
        assertThatThrownBy(newOrder()::confirm)
                .isInstanceOf(InvalidOrderStateTransitionException.class)
                .hasMessageContaining("CREATED -> CONFIRMED");
    }

    @Test
    void confirmedOrderCanNoLongerBeCancelled() {
        Order order = newOrder();
        order.markPaymentPending(PRICES, TOTAL);
        order.confirm();

        assertThatThrownBy(() -> order.cancel("too late"))
                .isInstanceOf(InvalidOrderStateTransitionException.class)
                .hasMessageContaining("CONFIRMED -> CANCELLED");
        assertThat(order.getFailureReason()).isNull();
    }

    @Test
    void stockReservedTwiceIsRejected() {
        Order order = newOrder();
        order.markPaymentPending(PRICES, TOTAL);

        assertThatThrownBy(() -> order.markPaymentPending(PRICES, TOTAL))
                .isInstanceOf(InvalidOrderStateTransitionException.class)
                .hasMessageContaining("PAYMENT_PENDING -> PAYMENT_PENDING");
    }

    /** Why an illegal transition skips the retry topics and goes straight to the DLT. */
    @Test
    void illegalTransitionIsANonRetryableFailure() {
        assertThat(new InvalidOrderStateTransitionException(UUID.randomUUID(), OrderStatus.CANCELLED, OrderStatus.CONFIRMED))
                .isInstanceOf(NonRetryableEventException.class);
    }

    @Test
    void rejectsEmptyOrdersAndNonPositiveQuantities() {
        assertThatThrownBy(() -> Order.create("jane@example.com", Map.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Order.create("jane@example.com", Map.of("SKU-001", 0)))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
