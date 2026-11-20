package dev.commerce.common.messaging;

/**
 * Base class for failures that will never succeed no matter how often the message is retried
 * (illegal state transition, unknown aggregate, invalid payload...).
 * <p>
 * {@link CommerceRetryableTopic} excludes this type from retries, so such a message skips the retry
 * topics and goes straight to the consumer's dead-letter topic. Retrying it would only add latency
 * and noise before the inevitable DLQ.
 */
public class NonRetryableEventException extends RuntimeException {

    public NonRetryableEventException(String message) {
        super(message);
    }

    public NonRetryableEventException(String message, Throwable cause) {
        super(message, cause);
    }
}
