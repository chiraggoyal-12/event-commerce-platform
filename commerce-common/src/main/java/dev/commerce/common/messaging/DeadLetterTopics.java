package dev.commerce.common.messaging;

/** Naming convention for per-consumer dead-letter topics: {@code <source-topic>-<service-name>-dlt}. */
public final class DeadLetterTopics {

    static final String DLT_SUFFIX_EXPRESSION = "-${spring.application.name}-dlt";

    public static String suffix(String serviceName) {
        return "-" + serviceName + "-dlt";
    }

    public static boolean isDeadLetterTopicOf(String topic, String serviceName) {
        return topic.endsWith(suffix(serviceName)) && topic.length() > suffix(serviceName).length();
    }

    /** {@code payment.requested-payment-service-dlt} -> {@code payment.requested}. */
    public static String sourceTopic(String deadLetterTopic, String serviceName) {
        if (!isDeadLetterTopicOf(deadLetterTopic, serviceName)) {
            throw new IllegalArgumentException(deadLetterTopic + " is not a dead-letter topic of " + serviceName);
        }
        return deadLetterTopic.substring(0, deadLetterTopic.length() - suffix(serviceName).length());
    }

    private DeadLetterTopics() {
    }
}
