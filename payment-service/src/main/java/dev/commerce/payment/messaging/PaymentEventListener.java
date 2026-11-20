package dev.commerce.payment.messaging;

import dev.commerce.common.messaging.CommerceRetryableTopic;
import dev.commerce.events.PaymentRequested;
import dev.commerce.events.Topics;
import dev.commerce.payment.service.PaymentService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * A gateway timeout ({@code PaymentGatewayTimeoutException}) propagates out of here, so the message
 * goes to the retry topics with exponential backoff and finally to
 * {@code payment.requested-payment-service-dlt}. That's the DLQ demo path (payment TIMEOUT mode).
 * Dedup happens inside PaymentService because the gateway call must stay outside the transaction.
 */
@Component
public class PaymentEventListener {

    private final PaymentService paymentService;

    public PaymentEventListener(PaymentService paymentService) {
        this.paymentService = paymentService;
    }

    @CommerceRetryableTopic
    @KafkaListener(topics = Topics.PAYMENT_REQUESTED)
    public void onPaymentRequested(PaymentRequested event) {
        paymentService.process(event);
    }
}
