package dev.commerce.payment.simulation;

/** Transient technical failure: the message should be retried, and dead-lettered if it keeps failing. */
public class PaymentGatewayTimeoutException extends RuntimeException {

    public PaymentGatewayTimeoutException(String message) {
        super(message);
    }
}
