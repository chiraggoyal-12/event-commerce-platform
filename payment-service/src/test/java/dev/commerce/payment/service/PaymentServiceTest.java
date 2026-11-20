package dev.commerce.payment.service;

import dev.commerce.common.idempotency.IdempotentConsumer;
import dev.commerce.common.messaging.EventPublisher;
import dev.commerce.events.PaymentFailed;
import dev.commerce.events.PaymentRequested;
import dev.commerce.events.PaymentSucceeded;
import dev.commerce.events.Topics;
import dev.commerce.payment.domain.Payment;
import dev.commerce.payment.domain.PaymentRepository;
import dev.commerce.payment.domain.PaymentStatus;
import dev.commerce.payment.simulation.PaymentGatewaySimulator;
import dev.commerce.payment.simulation.PaymentGatewaySimulator.ChargeResult;
import dev.commerce.payment.simulation.PaymentGatewayTimeoutException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Payment-specific branching around the gateway call. The gateway runs outside the transaction, so
 * the duplicate checks must happen <em>before</em> it: a redelivered request must never reach the
 * gateway a second time.
 */
@ExtendWith(MockitoExtension.class)
class PaymentServiceTest {

    @Mock
    private PaymentRepository payments;
    @Mock
    private PaymentGatewaySimulator gateway;
    @Mock
    private EventPublisher events;
    @Mock
    private IdempotentConsumer idempotent;
    @InjectMocks
    private PaymentService service;

    private final PaymentRequested request =
            PaymentRequested.of(UUID.randomUUID(), new BigDecimal("42.00"), "jane@example.com");

    @BeforeEach
    void claimRunsTheWork() {
        // The real claimAndRun runs the work inside one transaction (covered by IdempotentConsumerTest).
        lenient().when(idempotent.claimAndRun(anyString(), any(), any())).thenAnswer(inv -> {
            inv.<Runnable>getArgument(2).run();
            return true;
        });
        lenient().when(payments.save(any(Payment.class))).thenAnswer(inv -> inv.getArgument(0));
    }

    @Test
    void duplicateRequestIsNeverSentToTheGateway() {
        when(idempotent.isDuplicate(Topics.PAYMENT_REQUESTED, request)).thenReturn(true);

        service.process(request);

        verifyNoInteractions(gateway, events);
        verify(payments, never()).save(any());
    }

    @Test
    void orderThatAlreadyHasAPaymentIsNotChargedAgain() {
        when(payments.existsByOrderId(request.orderId())).thenReturn(true);

        service.process(request);

        verifyNoInteractions(gateway, events);
        verify(idempotent, never()).claimAndRun(anyString(), any(), any());
    }

    @Test
    void approvedChargeRecordsASucceededPaymentAndPublishesPaymentSucceeded() {
        when(gateway.charge(request.amount())).thenReturn(new ChargeResult.Approved());

        service.process(request);

        ArgumentCaptor<Payment> saved = ArgumentCaptor.forClass(Payment.class);
        verify(payments).save(saved.capture());
        assertThat(saved.getValue().getStatus()).isEqualTo(PaymentStatus.SUCCEEDED);
        assertThat(saved.getValue().getAmount()).isEqualByComparingTo("42.00");
        verify(events).publish(eq(Topics.PAYMENT_SUCCEEDED), any(PaymentSucceeded.class));
    }

    @Test
    void declinedChargeRecordsAFailedPaymentAndPublishesPaymentFailed() {
        when(gateway.charge(request.amount())).thenReturn(new ChargeResult.Declined("card declined (simulated)"));

        service.process(request);

        ArgumentCaptor<Payment> saved = ArgumentCaptor.forClass(Payment.class);
        verify(payments).save(saved.capture());
        assertThat(saved.getValue().getStatus()).isEqualTo(PaymentStatus.FAILED);
        assertThat(saved.getValue().getFailureReason()).isEqualTo("card declined (simulated)");
        verify(events).publish(eq(Topics.PAYMENT_FAILED), any(PaymentFailed.class));
    }

    @Test
    void gatewayTimeoutPropagatesForRetryAndRecordsNothing() {
        when(gateway.charge(request.amount())).thenThrow(new PaymentGatewayTimeoutException("timed out"));

        assertThatThrownBy(() -> service.process(request)).isInstanceOf(PaymentGatewayTimeoutException.class);

        verify(idempotent, never()).claimAndRun(anyString(), any(), any());
        verify(payments, never()).save(any());
        verifyNoInteractions(events);
    }
}
