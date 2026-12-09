package com.portfolio.saga.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.portfolio.saga.inventory.InventoryServiceApplication;
import com.portfolio.saga.order.OrderServiceApplication;
import com.portfolio.saga.payment.PaymentServiceApplication;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * The test that proves the whole thing actually works.
 *
 * <p>All three services run as genuinely separate Spring Boot applications, each with its own
 * database, communicating <em>only</em> through a real Kafka broker. There are no shared beans, no
 * direct method calls between services, and no mocks anywhere in the flow. If the saga completes,
 * it completed the way it would in production.
 *
 * <p>The compensation test is the important one: unit tests can verify each service in isolation,
 * but only an end-to-end run proves that a payment failure actually causes stock to be released —
 * across three processes, three transactions, and a message broker.
 */
class SagaEndToEndTest {

    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"))
                    .withDatabaseName("saga")
                    .withUsername("saga")
                    .withPassword("saga");

    private static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("apache/kafka:3.8.0"));

    private static ConfigurableApplicationContext orderApp;
    private static ConfigurableApplicationContext paymentApp;
    private static ConfigurableApplicationContext inventoryApp;

    private static final RestTemplate rest = new RestTemplate();
    private static String orderUrl;
    private static String inventoryUrl;

    @BeforeAll
    static void startEverything() {
        POSTGRES.start();
        KAFKA.start();

        // Separate databases per service. Sharing one would quietly violate the "database per
        // service" boundary the architecture depends on, and would let a test pass for the wrong
        // reason (e.g. a service reading another's table instead of consuming its event).
        createDatabase("orders_db");
        createDatabase("payments_db");
        createDatabase("inventory_db");

        orderApp     = launch(OrderServiceApplication.class,     "order-service",     "orders_db",    18081);
        paymentApp   = launch(PaymentServiceApplication.class,   "payment-service",   "payments_db",  18082);
        inventoryApp = launch(InventoryServiceApplication.class, "inventory-service", "inventory_db", 18083);

        orderUrl = "http://localhost:18081";
        inventoryUrl = "http://localhost:18083";
    }

    @AfterAll
    static void stopEverything() {
        for (var ctx : List.of(orderApp, paymentApp, inventoryApp)) {
            if (ctx != null) {
                ctx.close();
            }
        }
    }

    private static void createDatabase(String name) {
        try (var conn = java.sql.DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
             var stmt = conn.createStatement()) {
            stmt.execute("CREATE DATABASE " + name);
        } catch (Exception e) {
            throw new IllegalStateException("Could not create database " + name, e);
        }
    }

    private static ConfigurableApplicationContext launch(
            Class<?> app, String configName, String database, int port) {
        String jdbcUrl = POSTGRES.getJdbcUrl().replaceFirst("/[^/?]+(\\?|$)", "/" + database + "$1");

        // Passed as COMMAND-LINE ARGS, not via SpringApplicationBuilder.properties().
        // properties() populates the "defaultProperties" source, which sits at the BOTTOM of
        // Spring's precedence order -- so each service's own application.yml silently won and the
        // apps tried to connect to their production database names. Command-line args sit near the
        // top of the order and override the yml as intended.
        String[] args = {
                // Each service reads `<service>.yml`, not `application.yml`. All three jars are on
                // this JVM's single classpath, so three files named `application.yml` would collide
                // and only one would load -- leaving two services pointed at the wrong database and
                // the wrong Flyway locations. This launcher does not call the services' main()
                // methods, so it must set the config name itself.
                "--spring.config.name=" + configName,
                "--server.port=" + port,
                "--spring.datasource.url=" + jdbcUrl,
                "--spring.datasource.username=" + POSTGRES.getUsername(),
                "--spring.datasource.password=" + POSTGRES.getPassword(),
                "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
                // The saga's end-to-end latency is dominated by the outbox relay interval; the
                // 200ms default would make every assertion needlessly slow.
                "--outbox.poll-interval-ms=100",
                "--outbox.scheduler.enabled=true",
                "--spring.main.allow-bean-definition-overriding=true",
        };

        return new SpringApplicationBuilder(app).run(args);
    }

    private static HttpEntity<String> json(String body) {
        var headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        return new HttpEntity<>(body, headers);
    }

    private void stock(String sku, int quantity) {
        rest.postForEntity(inventoryUrl + "/api/stock",
                json("{\"sku\":\"" + sku + "\",\"quantity\":" + quantity + "}"), String.class);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> stockOf(String sku) {
        return rest.getForObject(inventoryUrl + "/api/stock/" + sku, Map.class);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> orderOf(String orderId) {
        return rest.getForObject(orderUrl + "/api/orders/" + orderId, Map.class);
    }

    private String createOrder(String sku, int quantity, BigDecimal unitPrice) {
        String body = """
                {"customerId":"cust-e2e","currency":"USD","lines":[
                  {"sku":"%s","quantity":%d,"unitPrice":%s}]}
                """.formatted(sku, quantity, unitPrice.toPlainString());

        @SuppressWarnings("unchecked")
        Map<String, Object> response = rest.postForObject(orderUrl + "/api/orders", json(body), Map.class);
        return (String) response.get("id");
    }

    @Test
    @DisplayName("HAPPY PATH: order → reserve → capture → CONFIRMED, across three services")
    void happyPathConfirmsOrder() {
        stock("E2E-HAPPY", 50);
        String orderId = createOrder("E2E-HAPPY", 2, new BigDecimal("15.00"));

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertThat(orderOf(orderId).get("status")).isEqualTo("CONFIRMED"));

        var order = orderOf(orderId);
        assertThat(order.get("reservationId")).as("inventory step completed").isNotNull();
        assertThat(order.get("paymentId")).as("payment step completed").isNotNull();

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            var stock = stockOf("E2E-HAPPY");
            assertThat(stock.get("available")).isEqualTo(48);
            assertThat(stock.get("reserved"))
                    .as("confirmation commits the hold into a permanent deduction")
                    .isEqualTo(0);
        });
    }

    @Test
    @DisplayName("COMPENSATION: payment declines → inventory is released → CANCELLED")
    void paymentFailureTriggersCompensation() {
        stock("E2E-COMPENSATE", 100);

        // 20 x 1000.00 = 20,000 which is above the gateway's 10,000 authorisation limit, so the
        // decline is deterministic rather than random.
        String orderId = createOrder("E2E-COMPENSATE", 20, new BigDecimal("1000.00"));

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertThat(orderOf(orderId).get("status")).isEqualTo("CANCELLED"));

        assertThat((String) orderOf(orderId).get("failureReason"))
                .as("the cancellation must explain itself")
                .contains("Payment failed");

        // THE assertion this whole architecture exists for: stock that was held during the failed
        // saga must be given back. Without compensation it would stay reserved forever and the
        // inventory would slowly leak away.
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            var stock = stockOf("E2E-COMPENSATE");
            assertThat(stock.get("available"))
                    .as("all 100 units returned to the available pool")
                    .isEqualTo(100);
            assertThat(stock.get("reserved"))
                    .as("no stock left dangling in a reserved state")
                    .isEqualTo(0);
        });
    }

    @Test
    @DisplayName("EARLY FAILURE: insufficient stock → CANCELLED with nothing to compensate")
    void insufficientStockCancelsImmediately() {
        stock("E2E-SCARCE", 2);
        String orderId = createOrder("E2E-SCARCE", 10, new BigDecimal("5.00"));

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertThat(orderOf(orderId).get("status")).isEqualTo("CANCELLED"));

        assertThat((String) orderOf(orderId).get("failureReason")).contains("Inventory unavailable");
        assertThat(orderOf(orderId).get("paymentId"))
                .as("payment must never have been attempted")
                .isNull();
        assertThat(stockOf("E2E-SCARCE").get("available")).isEqualTo(2);
    }

    @Test
    @DisplayName("client retries with the same Idempotency-Key create only one order")
    void idempotencyKeyPreventsDuplicateOrders() {
        stock("E2E-IDEM", 50);
        String key = "idem-" + UUID.randomUUID();

        var headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("Idempotency-Key", key);
        var request = new HttpEntity<>("""
                {"customerId":"cust-e2e","currency":"USD","lines":[
                  {"sku":"E2E-IDEM","quantity":1,"unitPrice":10.00}]}
                """, headers);

        @SuppressWarnings("unchecked")
        Map<String, Object> first = rest.postForObject(orderUrl + "/api/orders", request, Map.class);
        @SuppressWarnings("unchecked")
        Map<String, Object> second = rest.postForObject(orderUrl + "/api/orders", request, Map.class);

        assertThat(first.get("id")).isEqualTo(key);
        assertThat(second.get("id"))
                .as("a retried request must return the SAME order, not create a second one")
                .isEqualTo(key);

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertThat(orderOf(key).get("status")).isEqualTo("CONFIRMED"));

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(stockOf("E2E-IDEM").get("available"))
                        .as("only ONE unit consumed despite two POSTs")
                        .isEqualTo(49));
    }
}
