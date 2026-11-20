package dev.commerce.it;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import dev.commerce.events.Topics;
import dev.commerce.inventory.InventoryServiceApplication;
import dev.commerce.notification.NotificationServiceApplication;
import dev.commerce.order.OrderServiceApplication;
import dev.commerce.payment.PaymentServiceApplication;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

/**
 * The whole platform for one test class: Testcontainers Kafka, Postgres (one database per service,
 * like docker-compose) and Redis, plus the four real Spring Boot applications started in this JVM
 * against them.
 * <p>
 * All four service jars share this test classpath, and each contains its own {@code application.yml}
 * and {@code db/migration}. So every application is pointed explicitly at its own config file and
 * migrations in the source tree; otherwise they would all pick up whichever copy comes first on the
 * classpath.
 */
final class CommercePlatform implements AutoCloseable {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final Path PROJECT_ROOT = findProjectRoot();

    final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    /**
     * Same image and listener layout as docker-compose. (Testcontainers' KafkaContainer binds the
     * KRaft controller listener to 0.0.0.0, which Kafka 3.9 refuses to advertise, so the broker is
     * configured explicitly.) The host port is picked before startup so it can be advertised.
     */
    private final int kafkaHostPort = freePort();
    final GenericContainer<?> kafka = new GenericContainer<>(DockerImageName.parse("apache/kafka:3.9.0"))
            .withEnv(Map.ofEntries(
                    Map.entry("KAFKA_NODE_ID", "1"),
                    Map.entry("KAFKA_PROCESS_ROLES", "broker,controller"),
                    Map.entry("KAFKA_LISTENERS", "PLAINTEXT://:29092,PLAINTEXT_HOST://:9092,CONTROLLER://:9093"),
                    Map.entry("KAFKA_ADVERTISED_LISTENERS", "PLAINTEXT://localhost:29092,PLAINTEXT_HOST://localhost:" + kafkaHostPort),
                    Map.entry("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT"),
                    Map.entry("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093"),
                    Map.entry("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER"),
                    Map.entry("KAFKA_INTER_BROKER_LISTENER_NAME", "PLAINTEXT"),
                    Map.entry("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1"),
                    Map.entry("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1"),
                    Map.entry("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1"),
                    Map.entry("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0"),
                    Map.entry("CLUSTER_ID", "4L6g3nShT-eMCtK--X86sw")))
            .withExposedPorts(9092)
            .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withPortBindings(
                    new PortBinding(Ports.Binding.bindPort(kafkaHostPort), ExposedPort.tcp(9092))))
            .waitingFor(Wait.forLogMessage(".*Kafka Server started.*", 1).withStartupTimeout(Duration.ofMinutes(2)));
    final GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine")).withExposedPorts(6379);

    private final List<ConfigurableApplicationContext> started = new ArrayList<>();
    ConfigurableApplicationContext order;
    ConfigurableApplicationContext inventory;
    ConfigurableApplicationContext payment;
    ConfigurableApplicationContext notification;

    static CommercePlatform start() {
        CommercePlatform platform = new CommercePlatform();
        try {
            Startables.deepStart(platform.postgres, platform.kafka, platform.redis).join();
            platform.createDatabases("orders", "inventory", "payments", "notifications");
            platform.inventory = platform.startService(InventoryServiceApplication.class, "inventory-service", "inventory");
            platform.payment = platform.startService(PaymentServiceApplication.class, "payment-service", "payments");
            platform.notification = platform.startService(NotificationServiceApplication.class, "notification-service", "notifications");
            platform.order = platform.startService(OrderServiceApplication.class, "order-service", "orders");
            return platform;
        } catch (RuntimeException e) {
            platform.close();
            throw e;
        }
    }

    // ------------------------------------------------------------------ HTTP (the public API)

    UUID placeOrder(String sku, int quantity) {
        String body = "{\"customerEmail\":\"it@example.com\",\"items\":[{\"sku\":\"%s\",\"quantity\":%d}]}"
                .formatted(sku, quantity);
        HttpResponse<String> response = send(HttpRequest.newBuilder(uri(order, "/api/orders"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body)).build());
        if (response.statusCode() != 202) {
            throw new IllegalStateException("POST /api/orders returned " + response.statusCode() + ": " + response.body());
        }
        return UUID.fromString(readTree(response.body()).get("id").asText());
    }

    void setPaymentMode(String mode) {
        HttpResponse<String> response = send(HttpRequest.newBuilder(uri(payment, "/api/payments/simulation"))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString("{\"mode\":\"" + mode + "\"}")).build());
        if (response.statusCode() != 200) {
            throw new IllegalStateException("PUT /api/payments/simulation returned " + response.statusCode());
        }
    }

    // ------------------------------------------------------------------ database state, per service

    String orderStatus(UUID orderId) {
        return jdbc(order).queryForObject("select status from orders where id = ?", String.class, orderId);
    }

    Map<String, Object> orderRow(UUID orderId) {
        return jdbc(order).queryForMap("select status, total_amount, failure_reason from orders where id = ?", orderId);
    }

    List<BigDecimal> unitPrices(UUID orderId) {
        return jdbc(order).queryForList("select unit_price from order_items where order_id = ?", BigDecimal.class, orderId);
    }

    StockLevel stock(String sku) {
        return jdbc(inventory).queryForObject("select available_quantity, reserved_quantity from products where sku = ?",
                (rs, i) -> new StockLevel(rs.getInt(1), rs.getInt(2)), sku);
    }

    String reservationStatus(UUID orderId) {
        List<String> status = jdbc(inventory).queryForList("select status from reservations where order_id = ?", String.class, orderId);
        return status.isEmpty() ? "NONE" : status.get(0);
    }

    List<Map<String, Object>> payments(UUID orderId) {
        return jdbc(payment).queryForList("select status, amount, failure_reason from payments where order_id = ?", orderId);
    }

    List<String> notificationTypes(UUID orderId) {
        return jdbc(notification).queryForList(
                "select event_type from notifications where order_id = ? order by created_at", String.class, orderId);
    }

    int processedEvents(ConfigurableApplicationContext service) {
        return jdbc(service).queryForObject("select count(*) from processed_events", Integer.class);
    }

    record StockLevel(int available, int reserved) {
    }

    // ------------------------------------------------------------------ events actually published to Kafka

    record PublishedEvent(String topic, String type, UUID eventId, Instant occurredAt) {
    }

    /**
     * Reads every business topic from the beginning with a fresh consumer group and returns the events
     * keyed by this order, oldest first. Once {@code expected} events have arrived it keeps listening
     * for two more seconds, so an unexpected extra event (a duplicate, or a wrong branch) is caught too.
     */
    List<PublishedEvent> eventsFor(UUID orderId, int expected) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-observer-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        List<PublishedEvent> found = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(Topics.ALL);
            long deadline = System.currentTimeMillis() + 30_000;
            long settleUntil = Long.MAX_VALUE;
            while (System.currentTimeMillis() < Math.min(deadline, settleUntil)) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(250))) {
                    if (orderId.toString().equals(record.key())) {
                        found.add(toEvent(record));
                    }
                }
                if (found.size() >= expected && settleUntil == Long.MAX_VALUE) {
                    settleUntil = System.currentTimeMillis() + 2_000;
                }
            }
        }
        found.sort(Comparator.comparing(PublishedEvent::occurredAt));
        return found;
    }

    private static PublishedEvent toEvent(ConsumerRecord<String, String> record) {
        JsonNode json = readTree(record.value());
        Header type = record.headers().lastHeader("__TypeId__");
        JsonNode occurredAt = json.get("occurredAt");
        Instant when;
        if (occurredAt.isNumber()) { // Jackson's default: seconds with a nanosecond fraction
            BigDecimal seconds = occurredAt.decimalValue();
            when = Instant.ofEpochSecond(seconds.longValue(), seconds.remainder(BigDecimal.ONE).movePointRight(9).longValue());
        } else {
            when = Instant.parse(occurredAt.asText());
        }
        return new PublishedEvent(record.topic(),
                type == null ? null : new String(type.value(), StandardCharsets.UTF_8),
                UUID.fromString(json.get("eventId").asText()), when);
    }

    // ------------------------------------------------------------------ plumbing

    private ConfigurableApplicationContext startService(Class<?> application, String module, String database) {
        Path moduleDir = PROJECT_ROOT.resolve(module);
        String[] args = {
                "--spring.config.location=file:" + slashes(moduleDir.resolve("src/main/resources/application.yml")),
                "--spring.flyway.locations=filesystem:" + slashes(moduleDir.resolve("src/main/resources/db/migration")),
                "--server.port=0",
                "--spring.main.banner-mode=off",
                "--spring.datasource.url=jdbc:postgresql://" + postgres.getHost() + ":" + postgres.getMappedPort(5432) + "/" + database,
                "--spring.datasource.username=" + postgres.getUsername(),
                "--spring.datasource.password=" + postgres.getPassword(),
                "--spring.kafka.bootstrap-servers=" + kafkaBootstrapServers(),
                "--spring.kafka.listener.concurrency=1",
                "--spring.data.redis.host=" + redis.getHost(),
                "--spring.data.redis.port=" + redis.getMappedPort(6379),
                "--logging.level.root=WARN",
                "--logging.level.dev.commerce=INFO",
        };
        ConfigurableApplicationContext context = new SpringApplicationBuilder(application).run(args);
        started.add(context);
        return context;
    }

    String kafkaBootstrapServers() {
        return "localhost:" + kafkaHostPort;
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private void createDatabases(String... names) {
        try (Connection connection = DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
             Statement statement = connection.createStatement()) {
            for (String name : names) {
                statement.execute("create database " + name);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Could not create service databases", e);
        }
    }

    private static JdbcTemplate jdbc(ConfigurableApplicationContext service) {
        return service.getBean(JdbcTemplate.class);
    }

    private static URI uri(ConfigurableApplicationContext service, String path) {
        return URI.create("http://localhost:" + service.getEnvironment().getProperty("local.server.port") + path);
    }

    private static HttpResponse<String> send(HttpRequest request) {
        try {
            return HTTP.send(request, HttpResponse.BodyHandlers.ofString());
        } catch (IOException e) {
            throw new IllegalStateException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static JsonNode readTree(String json) {
        try {
            return JSON.readTree(json);
        } catch (IOException e) {
            throw new IllegalStateException("Not JSON: " + json, e);
        }
    }

    private static String slashes(Path path) {
        return path.toAbsolutePath().normalize().toString().replace('\\', '/');
    }

    /** The repository root, wherever the tests are launched from (Maven module dir or an IDE). */
    private static Path findProjectRoot() {
        for (Path dir = Path.of("").toAbsolutePath(); dir != null; dir = dir.getParent()) {
            if (Files.exists(dir.resolve("docker-compose.yml")) && Files.exists(dir.resolve("order-service"))) {
                return dir;
            }
        }
        throw new IllegalStateException("Run the integration tests from inside the repository");
    }

    @Override
    public void close() {
        for (int i = started.size() - 1; i >= 0; i--) {
            started.get(i).close();
        }
        redis.stop();
        kafka.stop();
        postgres.stop();
    }
}
