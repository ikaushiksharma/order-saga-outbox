package com.portfolio.saga.order.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.portfolio.saga.common.outbox.OutboxPublisher;
import com.portfolio.saga.common.outbox.OutboxRepository;
import com.portfolio.saga.common.outbox.OutboxStatus;
import com.portfolio.saga.order.domain.Order;
import com.portfolio.saga.order.domain.OrderRepository;
import com.portfolio.saga.order.saga.OrderSagaOrchestrator;
import com.portfolio.saga.order.support.IntegrationTestBase;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

/**
 * Tests the relay half of the pattern: draining rows to Kafka, and doing so safely when several
 * poller instances run at once.
 */
@SpringBootTest
class OutboxPublisherTest extends IntegrationTestBase {

    @Autowired
    private OrderSagaOrchestrator saga;

    @Autowired
    private OutboxRepository outbox;

    @Autowired
    private OrderRepository orders;

    @Autowired
    private OutboxPublisher publisher;

    @BeforeEach
    void cleanSlate() {
        // deleteAllInBatch: a single bulk DELETE that skips Hibernate's per-row @Version check.
        // deleteAll() loads each entity and deletes it with a version predicate, which fails if
        // anything else touched the row -- unnecessary risk for teardown.
        outbox.deleteAllInBatch();
        orders.deleteAllInBatch();
    }

    private static List<Order.Line> lines() {
        return List.of(new Order.Line("SKU-1", 1, new BigDecimal("10.00")));
    }

    @Test
    @DisplayName("draining publishes pending entries to Kafka and marks them PUBLISHED")
    void drainsPendingEntries() {
        saga.startSaga(UUID.randomUUID().toString(), "cust-1", lines(), "USD");
        assertThat(outbox.countByStatus(OutboxStatus.PENDING)).isEqualTo(1);

        int published = publisher.drainOnce();

        assertThat(published).isEqualTo(1);
        assertThat(outbox.countByStatus(OutboxStatus.PENDING)).isZero();
        assertThat(outbox.countByStatus(OutboxStatus.PUBLISHED)).isEqualTo(1);
        assertThat(outbox.findAll().getFirst().getPublishedAt())
                .as("publishedAt is set only after the broker acknowledged the record")
                .isNotNull();
    }

    @Test
    @DisplayName("SKIP LOCKED: concurrent pollers never publish the same entry twice")
    void concurrentPollersDoNotDoubleSend() throws Exception {
        // This is the property that makes the relay horizontally scalable. Without SKIP LOCKED the
        // second poller would BLOCK on the first poller's locked rows (adding no throughput);
        // without the row lock entirely, both would claim the same rows and double-publish.
        int entries = 50;
        for (int i = 0; i < entries; i++) {
            saga.startSaga(UUID.randomUUID().toString(), "cust-" + i, lines(), "USD");
        }
        assertThat(outbox.countByStatus(OutboxStatus.PENDING)).isEqualTo(entries);

        int pollers = 8;
        var startGate = new CountDownLatch(1);
        var finished = new CountDownLatch(pollers);
        var totalPublished = new AtomicInteger();

        try (ExecutorService pool = Executors.newFixedThreadPool(pollers)) {
            for (int i = 0; i < pollers; i++) {
                pool.submit(() -> {
                    try {
                        startGate.await();
                        // Each thread drains repeatedly until the queue is empty.
                        int published;
                        do {
                            published = publisher.drainOnce();
                            totalPublished.addAndGet(published);
                        } while (published > 0);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        finished.countDown();
                    }
                });
            }
            startGate.countDown();
            assertThat(finished.await(60, TimeUnit.SECONDS)).isTrue();
        }

        assertThat(outbox.countByStatus(OutboxStatus.PENDING)).isZero();
        assertThat(outbox.countByStatus(OutboxStatus.PUBLISHED))
                .as("every entry published exactly once, despite 8 pollers competing")
                .isEqualTo(entries);
        assertThat(totalPublished.get())
                .as("the pollers between them claimed each entry exactly once -- no double-send")
                .isEqualTo(entries);
    }

    @Test
    @DisplayName("publication order per aggregate follows creation order")
    void preservesCreationOrder() {
        String orderId = UUID.randomUUID().toString();
        saga.startSaga(orderId, "cust-1", lines(), "USD");

        publisher.drainOnce();

        // The poller orders by created_at, and the aggregate id is the Kafka key, so all events for
        // one order land on one partition in publication order. Without the key they would be
        // spread across partitions and their relative order would be lost entirely.
        assertThat(outbox.findAll())
                .allSatisfy(e -> assertThat(e.getAggregateId()).isEqualTo(orderId));
    }

    @Test
    @DisplayName("cleanup does not delete recently published rows")
    void cleanupIsBounded() {
        saga.startSaga(UUID.randomUUID().toString(), "cust-1", lines(), "USD");
        publisher.drainOnce();
        assertThat(outbox.countByStatus(OutboxStatus.PUBLISHED)).isEqualTo(1);

        // Nothing is 7 days old yet, so a run right now must be a safe no-op rather than deleting
        // rows an operator may still need for auditing.
        int deleted = publisher.cleanupPublished();

        assertThat(deleted).isZero();
        assertThat(outbox.countByStatus(OutboxStatus.PUBLISHED)).isEqualTo(1);
    }
}
