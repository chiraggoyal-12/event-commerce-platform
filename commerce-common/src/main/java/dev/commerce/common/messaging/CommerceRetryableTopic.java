package dev.commerce.common.messaging;

import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.retry.annotation.Backoff;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * The platform-wide consumer retry policy: a {@link RetryableTopic} meta-annotation, so every
 * {@code @KafkaListener} gets identical semantics from one place.
 * <ul>
 *   <li><b>Non-blocking retries</b> with exponential backoff (default 1s, 2s, 4s; capped at 10s).
 *       A failing message is moved to a retry topic, so it doesn't block the partition behind it.</li>
 *   <li><b>Per-consumer topics.</b> Suffixes include {@code spring.application.name}, e.g.
 *       {@code order.confirmed-inventory-service-retry-0} and
 *       {@code order.confirmed-inventory-service-dlt}. Without this, inventory and notification
 *       (which both consume {@code order.confirmed}) would share retry topics and consume each
 *       other's retries.</li>
 *   <li><b>No retries for hopeless failures.</b> {@link NonRetryableEventException} (and Spring's
 *       built-in fatal types such as deserialization errors) go straight to the DLT.</li>
 * </ul>
 * Attempts, delays and retry-consumer concurrency are overridable via {@code commerce.kafka.retry.*}
 * (tests use short delays).
 */
@Target({ElementType.METHOD, ElementType.ANNOTATION_TYPE})
@Retention(RetentionPolicy.RUNTIME)
@Documented
@RetryableTopic(
        attempts = "${commerce.kafka.retry.attempts:4}",
        backoff = @Backoff(
                delayExpression = "${commerce.kafka.retry.initial-delay-ms:1000}",
                multiplierExpression = "${commerce.kafka.retry.multiplier:2.0}",
                maxDelayExpression = "${commerce.kafka.retry.max-delay-ms:10000}"),
        exclude = NonRetryableEventException.class,
        traversingCauses = "true",
        retryTopicSuffix = "-${spring.application.name}-retry",
        dltTopicSuffix = DeadLetterTopics.DLT_SUFFIX_EXPRESSION,
        topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE,
        // Same partition count as the business topics: the dead-letter publisher forwards a failed
        // record to the SAME partition number, so with fewer partitions it would warn and fall back
        // to producer-chosen partitions (all retries funnelled through partition 0).
        numPartitions = "${commerce.kafka.partitions:3}",
        // Retry and DLT topics see only failing traffic: one consumer each instead of the main
        // listener's 3 keeps the per-service consumer/thread count (and memory) down.
        concurrency = "${commerce.kafka.retry.concurrency:1}")
public @interface CommerceRetryableTopic {
}
