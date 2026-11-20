package dev.commerce.common.messaging;

import dev.commerce.events.DomainEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Publishes domain events to Kafka, keyed by orderId.
 * <p>
 * When called inside a DB transaction the send is deferred until <em>after commit</em>, so we never
 * announce a state change that was rolled back. (The remaining gap - commit succeeds but the send
 * fails - is closed by the transactional outbox in the reliability stage.)
 */
public class EventPublisher {

    private static final Logger log = LoggerFactory.getLogger(EventPublisher.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public EventPublisher(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publish(String topic, DomainEvent event) {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    send(topic, event);
                }
            });
        } else {
            send(topic, event);
        }
    }

    private void send(String topic, DomainEvent event) {
        kafkaTemplate.send(topic, event.orderId().toString(), event).whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to publish {} eventId={} orderId={} to {}",
                        event.getClass().getSimpleName(), event.eventId(), event.orderId(), topic, ex);
            } else {
                log.info("Published {} eventId={} orderId={} -> {}-{}@{}",
                        event.getClass().getSimpleName(), event.eventId(), event.orderId(), topic,
                        result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
            }
        });
    }
}
