package dev.commerce.common.messaging;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Per-consumer DLT naming: the admin endpoint must only ever touch its own service's DLTs. */
class DeadLetterTopicsTest {

    @Test
    void dltNameIsSourceTopicPlusServiceSuffix() {
        assertThat(DeadLetterTopics.suffix("inventory-service")).isEqualTo("-inventory-service-dlt");
        assertThat(DeadLetterTopics.sourceTopic("order.confirmed-inventory-service-dlt", "inventory-service"))
                .isEqualTo("order.confirmed");
    }

    @Test
    void recognisesOnlyItsOwnDeadLetterTopics() {
        assertThat(DeadLetterTopics.isDeadLetterTopicOf("order.confirmed-inventory-service-dlt", "inventory-service")).isTrue();
        assertThat(DeadLetterTopics.isDeadLetterTopicOf("order.confirmed-notification-service-dlt", "inventory-service")).isFalse();
        assertThat(DeadLetterTopics.isDeadLetterTopicOf("order.confirmed", "inventory-service")).isFalse();
        assertThat(DeadLetterTopics.isDeadLetterTopicOf("-inventory-service-dlt", "inventory-service")).isFalse();
    }

    @Test
    void refusesToMapAForeignTopic() {
        assertThatThrownBy(() -> DeadLetterTopics.sourceTopic("order.confirmed-notification-service-dlt", "inventory-service"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
