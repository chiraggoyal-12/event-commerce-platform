package dev.commerce.common.dlq;

import dev.commerce.common.messaging.DeadLetterTopics;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.retrytopic.RetryTopicHeaders;
import org.springframework.kafka.support.KafkaHeaders;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

/**
 * Inspect and replay this service's dead-letter topics.
 * <p>
 * Reading uses a throwaway consumer with manual partition assignment and <b>no consumer group</b>,
 * so inspecting never moves any real consumer's offsets. Replay republishes the original key, value
 * and headers (minus the DLT / retry bookkeeping headers) to the <em>source</em> topic. The message
 * is left in the DLT, which acts as an audit log. Replaying twice is harmless because every
 * consumer dedupes on eventId.
 * <p>
 * Note that the source topic may have other consumer groups: e.g. replaying inventory's DLT of
 * {@code order.confirmed} also redelivers to notification-service, which already processed that
 * eventId and skips it. That redelivery is safe only because of the idempotency guard.
 */
public class DeadLetterAdmin {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterAdmin.class);

    /** Headers added by the DLT / retry-topic machinery; stripped on replay so the message starts fresh. */
    private static final Predicate<String> BOOKKEEPING_HEADER = name -> name.startsWith("kafka_exception-")
            || name.startsWith("kafka_dlt-") || name.startsWith("retry_topic-") || name.startsWith("kafka_original-");

    public static final String REPLAYED_FROM_HEADER = "commerce-replayed-from";

    private static final Duration POLL = Duration.ofMillis(500);
    private static final int MAX_EMPTY_POLLS = 6;

    private final String bootstrapServers;
    private final String serviceName;

    public DeadLetterAdmin(String bootstrapServers, String serviceName) {
        this.bootstrapServers = bootstrapServers;
        this.serviceName = serviceName;
    }

    public record TopicSummary(String topic, String sourceTopic, long messageCount) {
    }

    /**
     * @param attempts how many times the consumer tried the message before dead-lettering it:
     *                 1 for a non-retryable failure, {@code commerce.kafka.retry.attempts} for a
     *                 transient one that never recovered
     */
    public record DeadLetter(String topic, int partition, long offset, Instant timestamp, String key,
                             String eventType, String sourceTopic, Integer attempts, String exceptionClass,
                             String exceptionMessage, String payload) {
    }

    public record ReplayResult(String deadLetterTopic, String targetTopic, int replayed, List<String> positions) {
    }

    public List<TopicSummary> listTopics() {
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers));
             KafkaConsumer<String, byte[]> consumer = newConsumer()) {
            List<String> dlts = admin.listTopics().names().get(10, TimeUnit.SECONDS).stream()
                    .filter(t -> DeadLetterTopics.isDeadLetterTopicOf(t, serviceName))
                    .sorted()
                    .toList();
            List<TopicSummary> result = new ArrayList<>();
            for (String dlt : dlts) {
                List<TopicPartition> partitions = partitionsOf(consumer, dlt);
                Map<TopicPartition, Long> begin = consumer.beginningOffsets(partitions);
                Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
                long count = partitions.stream().mapToLong(tp -> end.get(tp) - begin.get(tp)).sum();
                result.add(new TopicSummary(dlt, DeadLetterTopics.sourceTopic(dlt, serviceName), count));
            }
            return result;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while listing topics", e);
        } catch (Exception e) {
            throw new IllegalStateException("Could not list dead-letter topics: " + e.getMessage(), e);
        }
    }

    public List<DeadLetter> read(String deadLetterTopic, int limit) {
        requireOwnDlt(deadLetterTopic);
        return readRecords(deadLetterTopic, r -> true, limit).stream().map(this::toView).toList();
    }

    /** Replays one message (partition + offset), or every message in the topic when both are null. */
    public ReplayResult replay(String deadLetterTopic, Integer partition, Long offset) {
        requireOwnDlt(deadLetterTopic);
        String target = DeadLetterTopics.sourceTopic(deadLetterTopic, serviceName);
        Predicate<ConsumerRecord<String, byte[]>> selector = partition == null
                ? r -> true
                : r -> r.partition() == partition && r.offset() == offset;

        List<ConsumerRecord<String, byte[]>> records = readRecords(deadLetterTopic, selector, Integer.MAX_VALUE);
        if (partition != null && records.isEmpty()) {
            throw new IllegalArgumentException("No message at %s-%d@%d".formatted(deadLetterTopic, partition, offset));
        }

        List<String> positions = new ArrayList<>();
        try (KafkaProducer<String, byte[]> producer = newProducer()) {
            for (ConsumerRecord<String, byte[]> r : records) {
                RecordHeaders headers = new RecordHeaders();
                for (Header h : r.headers()) {
                    if (!BOOKKEEPING_HEADER.test(h.key()) && !REPLAYED_FROM_HEADER.equals(h.key())) {
                        headers.add(h);
                    }
                }
                headers.add(REPLAYED_FROM_HEADER,
                        "%s-%d@%d".formatted(deadLetterTopic, r.partition(), r.offset()).getBytes(StandardCharsets.UTF_8));
                producer.send(new ProducerRecord<>(target, null, r.key(), r.value(), headers)).get(10, TimeUnit.SECONDS);
                positions.add("%d@%d".formatted(r.partition(), r.offset()));
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted during replay", e);
        } catch (Exception e) {
            throw new IllegalStateException("Replay failed after " + positions.size() + " message(s): " + e.getMessage(), e);
        }
        log.warn("Replayed {} message(s) from {} to {}: {}", positions.size(), deadLetterTopic, target, positions);
        return new ReplayResult(deadLetterTopic, target, positions.size(), positions);
    }

    private List<ConsumerRecord<String, byte[]>> readRecords(String topic,
                                                            Predicate<ConsumerRecord<String, byte[]>> selector,
                                                            int limit) {
        List<ConsumerRecord<String, byte[]>> out = new ArrayList<>();
        try (KafkaConsumer<String, byte[]> consumer = newConsumer()) {
            List<TopicPartition> partitions = partitionsOf(consumer, topic);
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);

            int emptyPolls = 0;
            while (out.size() < limit && !reachedEnd(consumer, partitions, end) && emptyPolls < MAX_EMPTY_POLLS) {
                var batch = consumer.poll(POLL);
                emptyPolls = batch.isEmpty() ? emptyPolls + 1 : 0;
                for (ConsumerRecord<String, byte[]> r : batch) {
                    if (r.offset() < end.get(new TopicPartition(r.topic(), r.partition())) && selector.test(r)) {
                        out.add(r);
                        if (out.size() >= limit) {
                            break;
                        }
                    }
                }
            }
        }
        out.sort(Comparator.comparing(ConsumerRecord<String, byte[]>::timestamp));
        return out;
    }

    private static boolean reachedEnd(KafkaConsumer<?, ?> consumer, List<TopicPartition> partitions,
                                      Map<TopicPartition, Long> end) {
        return partitions.stream().allMatch(tp -> consumer.position(tp) >= end.get(tp));
    }

    private static List<TopicPartition> partitionsOf(KafkaConsumer<?, ?> consumer, String topic) {
        List<PartitionInfo> infos = consumer.partitionsFor(topic, Duration.ofSeconds(10));
        if (infos == null || infos.isEmpty()) {
            throw new IllegalArgumentException("Topic " + topic + " does not exist");
        }
        return infos.stream().map(p -> new TopicPartition(topic, p.partition())).toList();
    }

    private DeadLetter toView(ConsumerRecord<String, byte[]> r) {
        return new DeadLetter(r.topic(), r.partition(), r.offset(), Instant.ofEpochMilli(r.timestamp()), r.key(),
                header(r, "__TypeId__"),
                DeadLetterTopics.sourceTopic(r.topic(), serviceName),
                attempts(r),
                rootCause(r),
                truncate(header(r, KafkaHeaders.EXCEPTION_MESSAGE), 1000),
                r.value() == null ? null : new String(r.value(), StandardCharsets.UTF_8));
    }

    /**
     * The listener's own exception is wrapped in ListenerExecutionFailedException; the cause header
     * names the real failure (e.g. PaymentGatewayTimeoutException).
     */
    private static String rootCause(ConsumerRecord<?, ?> r) {
        String cause = header(r, KafkaHeaders.EXCEPTION_CAUSE_FQCN);
        return cause != null ? cause : header(r, KafkaHeaders.EXCEPTION_FQCN);
    }

    /**
     * Attempts actually made before dead-lettering. Spring's retry-topic machinery stores the number
     * of the <em>next</em> attempt (a 4-byte big-endian int) each time it forwards a record, so a
     * record that failed once on the main topic arrives in the DLT with 2. We subtract one.
     */
    private static Integer attempts(ConsumerRecord<?, ?> r) {
        Header h = r.headers().lastHeader(RetryTopicHeaders.DEFAULT_HEADER_ATTEMPTS);
        if (h == null || h.value().length != Integer.BYTES) {
            return null;
        }
        return ByteBuffer.wrap(h.value()).getInt() - 1;
    }

    private static String header(ConsumerRecord<?, ?> r, String name) {
        Header h = r.headers().lastHeader(name);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }

    private static String truncate(String s, int max) {
        return s == null || s.length() <= max ? s : s.substring(0, max) + "...";
    }

    private void requireOwnDlt(String topic) {
        if (!DeadLetterTopics.isDeadLetterTopicOf(topic, serviceName)) {
            throw new IllegalArgumentException(
                    topic + " is not a dead-letter topic of " + serviceName + " (expected suffix "
                            + DeadLetterTopics.suffix(serviceName) + ")");
        }
    }

    private KafkaConsumer<String, byte[]> newConsumer() {
        return new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ConsumerConfig.CLIENT_ID_CONFIG, serviceName + "-dlq-admin-" + UUID.randomUUID(),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500),
                new StringDeserializer(), new ByteArrayDeserializer());
    }

    private KafkaProducer<String, byte[]> newProducer() {
        return new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ProducerConfig.ACKS_CONFIG, "all",
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true),
                new StringSerializer(), new ByteArraySerializer());
    }
}
