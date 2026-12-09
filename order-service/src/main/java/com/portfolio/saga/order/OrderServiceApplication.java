package com.portfolio.saga.order;

import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Saga orchestrator.
 *
 * <p>Component scanning explicitly includes {@code com.portfolio.saga.common} so the shared outbox
 * and idempotency infrastructure is picked up. Entity and repository scanning are widened for the
 * same reason — the outbox tables live in the common module but in this service's database.
 */
@SpringBootApplication(scanBasePackages = {"com.portfolio.saga.order", "com.portfolio.saga.common"})
@EntityScan(basePackages = {"com.portfolio.saga.order", "com.portfolio.saga.common"})
@EnableJpaRepositories(basePackages = {"com.portfolio.saga.order", "com.portfolio.saga.common"})
@EnableScheduling
public class OrderServiceApplication {

    public static void main(String[] args) {
        new SpringApplicationBuilder(OrderServiceApplication.class)
                // Config file is `order-service.yml`, not `application.yml`.
                //
                // The e2e test boots all three services in ONE JVM, so all three jars are on one
                // classpath. With three files named `application.yml`, only the first one found
                // would be loaded and the other two services would silently start with the wrong
                // datasource and the wrong Flyway locations. Naming the file after the service
                // makes each config unambiguous, and works identically for a standalone `java -jar`.
                .properties("spring.config.name=order-service")
                .run(args);
    }
}
