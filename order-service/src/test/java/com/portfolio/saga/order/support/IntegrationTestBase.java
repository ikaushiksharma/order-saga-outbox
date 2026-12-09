package com.portfolio.saga.order.support;

import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Shared Postgres + Kafka containers.
 *
 * <p>Real infrastructure, not embedded fakes or mocks. The claims this project makes are
 * <em>"the outbox row and the business row commit atomically"</em> and <em>"a duplicate delivery is
 * suppressed by a primary key constraint"</em>. Both are properties of Postgres, and an H2 or
 * in-memory substitute would not exercise {@code SKIP LOCKED}, partial indexes, or the real
 * constraint semantics that make them true.
 *
 * <p>Containers are {@code static} and started once per JVM, then shared. Ryuk reaps them at exit.
 */
public abstract class IntegrationTestBase {

    protected static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"))
                    .withDatabaseName("saga")
                    .withUsername("saga")
                    .withPassword("saga");

    protected static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("apache/kafka:3.8.0"));

    static {
        POSTGRES.start();
        KAFKA.start();
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        // Poll fast so tests do not spend most of their runtime waiting on the scheduler.
        registry.add("outbox.poll-interval-ms", () -> "100");
    }
}
