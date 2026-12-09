package com.portfolio.saga.order.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.annotation.DirtiesContext;

/**
 * Verifies the timer itself, with the scheduler switched back on.
 *
 * <p>Kept separate from {@code OutboxPublisherTest} on purpose. That class asserts on outbox row
 * state and must be the only writer; this one asserts that a background thread does the work
 * <em>without</em> being asked, which requires the opposite setup. Mixing the two produces a test
 * that races itself.
 *
 * <p>This is also the regression guard for the {@code @Transactional} self-invocation bug: with the
 * scheduling method on the publisher bean, the drain silently ran outside a transaction and nothing
 * was ever published. This test fails loudly if that regresses.
 */
@SpringBootTest
@TestPropertySource(properties = {
        "outbox.scheduler.enabled=true",
        "outbox.poll-interval-ms=100"
})
// MANDATORY here, not hygiene. Spring's TestContext framework CACHES application contexts across
// test classes for speed, so without this the scheduler-enabled context stays alive after this
// class finishes -- and its background poller keeps draining the shared Postgres while other test
// classes are asserting on outbox row state. That produced a genuine cross-test failure
// (34 of 50 rows published by the stray poller). Closing the context stops the timer.
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class OutboxSchedulerIntegrationTest extends IntegrationTestBase {

    @Autowired
    private OrderSagaOrchestrator saga;

    @Autowired
    private OutboxRepository outbox;

    @Autowired
    private OrderRepository orders;

    @BeforeEach
    void cleanSlate() {
        outbox.deleteAllInBatch();
        orders.deleteAllInBatch();
    }

    @Test
    @DisplayName("the scheduled relay drains the outbox with no manual trigger")
    void schedulerDrainsAutomatically() {
        saga.startSaga(UUID.randomUUID().toString(), "cust-1",
                List.of(new Order.Line("SKU-1", 1, new BigDecimal("10.00"))), "USD");

        // Nothing else calls drainOnce here. If the transaction proxy is bypassed, the drain throws
        // TransactionRequiredException, the scheduler logs it, and this never converges.
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            assertThat(outbox.countByStatus(OutboxStatus.PENDING)).isZero();
            assertThat(outbox.countByStatus(OutboxStatus.PUBLISHED)).isEqualTo(1);
        });
    }
}
