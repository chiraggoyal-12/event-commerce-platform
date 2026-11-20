package dev.commerce.payment.service;

import dev.commerce.common.idempotency.IdempotentConsumer;
import dev.commerce.common.messaging.EventPublisher;
import dev.commerce.events.PaymentFailed;
import dev.commerce.events.PaymentRequested;
import dev.commerce.events.PaymentSucceeded;
import dev.commerce.events.Topics;
import dev.commerce.payment.domain.Payment;
import dev.commerce.payment.domain.PaymentRepository;
import dev.commerce.payment.simulation.PaymentGatewaySimulator;
import dev.commerce.payment.simulation.PaymentGatewaySimulator.ChargeResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;
import java.util.UUID;

@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    static final String CONSUMER = Topics.PAYMENT_REQUESTED;

    private final PaymentRepository payments;
    private final PaymentGatewaySimulator gateway;
    private final EventPublisher events;
    private final IdempotentConsumer idempotent;

    public PaymentService(PaymentRepository payments, PaymentGatewaySimulator gateway, EventPublisher events,
                          IdempotentConsumer idempotent) {
        this.payments = payments;
        this.gateway = gateway;
        this.events = events;
        this.idempotent = idempotent;
    }

    /**
     * The gateway call deliberately happens OUTSIDE the DB transaction: holding a pooled connection
     * open across a slow remote call is how one sick dependency exhausts the pool. So the flow is:
     * <ol>
     *   <li>pre-check: skip if this eventId was already handled (Redis fast path, then Postgres) or
     *       this order already has a payment;</li>
     *   <li>charge via the gateway. A timeout throws here, and the message is retried with backoff,
     *       then dead-lettered;</li>
     *   <li>one transaction: claim the eventId in processed_events (the authoritative guard) + save
     *       the payment + publish the result after commit.</li>
     * </ol>
     * The unique constraint on payments.order_id is the last line of defence against a double charge
     * record. (A real gateway would also get an idempotency key, the orderId, so a retried charge
     * after a timeout can't bill twice.)
     */
    public void process(PaymentRequested request) {
        if (idempotent.isDuplicate(CONSUMER, request)) {
            return;
        }
        if (payments.existsByOrderId(request.orderId())) {
            log.info("Payment for order {} already recorded (eventId {} is new), skipping", request.orderId(), request.eventId());
            return;
        }

        ChargeResult result = gateway.charge(request.amount());

        idempotent.claimAndRun(CONSUMER, request, () -> {
            if (payments.existsByOrderId(request.orderId())) {
                log.info("Payment for order {} recorded concurrently, skipping", request.orderId());
                return;
            }
            if (result instanceof ChargeResult.Declined declined) {
                Payment payment = payments.save(Payment.failed(request.orderId(), request.amount(), declined.reason()));
                events.publish(Topics.PAYMENT_FAILED, PaymentFailed.of(request.orderId(), payment.getId(), declined.reason()));
                log.info("Payment for order {} declined: {}", request.orderId(), declined.reason());
            } else {
                Payment payment = payments.save(Payment.succeeded(request.orderId(), request.amount()));
                events.publish(Topics.PAYMENT_SUCCEEDED, PaymentSucceeded.of(request.orderId(), payment.getId(), payment.getAmount()));
                log.info("Payment for order {} succeeded ({})", request.orderId(), request.amount());
            }
        });
    }

    @Transactional(readOnly = true)
    public Optional<Payment> findByOrderId(UUID orderId) {
        return payments.findByOrderId(orderId);
    }
}
