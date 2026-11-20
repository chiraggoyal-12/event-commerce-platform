package dev.commerce.common.messaging;

import dev.commerce.common.dlq.DeadLetterAdmin;
import dev.commerce.common.dlq.DeadLetterController;
import dev.commerce.common.idempotency.IdempotentConsumer;
import dev.commerce.common.idempotency.NoOpProcessedEventCache;
import dev.commerce.common.idempotency.ProcessedEventCache;
import dev.commerce.common.idempotency.RedisProcessedEventCache;
import dev.commerce.common.metrics.ListenerTimingInterceptor;
import dev.commerce.events.Topics;
import io.lettuce.core.ClientOptions;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.autoconfigure.data.redis.LettuceClientConfigurationBuilderCustomizer;
import org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.DefaultKafkaProducerFactoryCustomizer;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.autoconfigure.orm.jpa.HibernateJpaAutoConfiguration;
import org.springframework.boot.autoconfigure.transaction.TransactionAutoConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.RecordInterceptor;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.RestController;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

@AutoConfiguration(after = {KafkaAutoConfiguration.class, HibernateJpaAutoConfiguration.class,
        JdbcTemplateAutoConfiguration.class, TransactionAutoConfiguration.class, RedisAutoConfiguration.class})
public class CommerceMessagingAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public EventPublisher eventPublisher(KafkaTemplate<String, Object> kafkaTemplate) {
        return new EventPublisher(kafkaTemplate);
    }

    /**
     * Domain events are serialized as JSON, but the producer must also be able to forward raw
     * {@code byte[]}: when a message can't even be deserialized (a poison pill), the dead-letter
     * publisher sends the original bytes to the DLT. Plain JsonSerializer would turn them into a
     * base64 string, and the message could no longer be replayed.
     */
    @Bean
    @SuppressWarnings({"unchecked", "rawtypes"})
    public DefaultKafkaProducerFactoryCustomizer commerceValueSerializer() {
        return rawFactory -> {
            DefaultKafkaProducerFactory<Object, Object> factory = (DefaultKafkaProducerFactory) rawFactory;
            Map<Class<?>, Serializer<?>> delegates = new LinkedHashMap<>();
            delegates.put(byte[].class, new ByteArraySerializer());
            delegates.put(Object.class, new JsonSerializer<>());
            factory.setValueSerializerSupplier(() -> new DelegatingByTypeSerializer(delegates, true));
        };
    }

    /**
     * Every service declares the full set of business topics. Creation is idempotent, so whichever
     * service starts first provisions them and nobody depends on broker auto-creation. Retry and
     * dead-letter topics are created by the {@link CommerceRetryableTopic} machinery.
     */
    @Bean
    public KafkaAdmin.NewTopics commerceTopics(@Value("${commerce.kafka.partitions:3}") int partitions) {
        return new KafkaAdmin.NewTopics(Topics.ALL.stream()
                .map(name -> TopicBuilder.name(name).partitions(partitions).replicas(1).build())
                .toArray(NewTopic[]::new));
    }

    /**
     * Redis fast path for duplicate detection; a no-op (Postgres only) when disabled or when no
     * Redis is configured. TTL is short on purpose: Postgres is the durable record.
     */
    @Bean
    @ConditionalOnMissingBean
    public ProcessedEventCache processedEventCache(ObjectProvider<StringRedisTemplate> redis,
                                                   @Value("${spring.application.name}") String serviceName,
                                                   @Value("${commerce.idempotency.cache.enabled:true}") boolean enabled,
                                                   @Value("${commerce.idempotency.cache.ttl:10m}") Duration ttl,
                                                   ObjectProvider<MeterRegistry> meterRegistry) {
        StringRedisTemplate template = redis.getIfAvailable();
        if (!enabled || template == null) {
            return new NoOpProcessedEventCache();
        }
        return new RedisProcessedEventCache(template, serviceName, ttl, meterRegistry.getIfAvailable());
    }

    @Bean
    @ConditionalOnMissingBean
    public IdempotentConsumer idempotentConsumer(JdbcTemplate jdbc, PlatformTransactionManager txManager,
                                                 ProcessedEventCache processedEventCache,
                                                 ObjectProvider<MeterRegistry> meterRegistry) {
        return new IdempotentConsumer(jdbc, new TransactionTemplate(txManager), processedEventCache,
                meterRegistry.getIfAvailable());
    }

    /**
     * Redis is optional for correctness, so it must fail <em>fast</em>: by default Lettuce queues
     * commands while reconnecting and every call would hang until the command timeout. Rejecting
     * commands while disconnected makes an outage cost microseconds per call instead of the full
     * timeout, and callers fall back to Postgres immediately. Boot's other client options (connect
     * timeout, timeout options) are preserved.
     */
    @Bean
    @ConditionalOnClass(ClientOptions.class)
    public LettuceClientConfigurationBuilderCustomizer commerceRedisFailFast() {
        return builder -> {
            ClientOptions current = builder.build().getClientOptions().orElseGet(() -> ClientOptions.builder().build());
            builder.clientOptions(current.mutate()
                    .disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS)
                    .build());
        };
    }

    /**
     * Per-listener processing-time histogram. Boot applies a single RecordInterceptor bean to the
     * auto-configured listener container factory, which also builds the retry and DLT containers.
     */
    @Bean
    @ConditionalOnMissingBean(RecordInterceptor.class)
    public RecordInterceptor<Object, Object> listenerTimingInterceptor(MeterRegistry meterRegistry) {
        return new ListenerTimingInterceptor(meterRegistry);
    }

    @Bean
    @ConditionalOnMissingBean
    public DeadLetterAdmin deadLetterAdmin(KafkaProperties kafkaProperties,
                                           @Value("${spring.application.name}") String serviceName) {
        return new DeadLetterAdmin(String.join(",", kafkaProperties.getBootstrapServers()), serviceName);
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(RestController.class)
    @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
    static class DeadLetterWebConfiguration {

        @Bean
        public DeadLetterController deadLetterController(DeadLetterAdmin admin) {
            return new DeadLetterController(admin);
        }
    }
}
