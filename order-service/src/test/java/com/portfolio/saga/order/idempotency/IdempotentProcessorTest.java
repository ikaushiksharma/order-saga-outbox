package com.portfolio.saga.order.idempotency;

import static org.assertj.core.api.Assertions.assertThat;

import com.portfolio.saga.common.idempotency.IdempotentProcessor;
import com.portfolio.saga.common.idempotency.ProcessedMessageRepository;
import com.portfolio.saga.order.support.IntegrationTestBase;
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
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Proves that at-least-once delivery becomes effectively-once processing.
 *
 * <p>The concurrency test here is the important one. A naive "check then act" implementation passes
 * every sequential test and fails only under simultaneous delivery — which is exactly what happens
 * during a consumer group rebalance, and exactly when the consequences are worst.
 */
@SpringBootTest
class IdempotentProcessorTest extends IntegrationTestBase {

    private static final String GROUP = "test-group";

    @Autowired
    private IdempotentProcessor processor;

    @Autowired
    private ProcessedMessageRepository processed;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @BeforeEach
    void cleanSlate() {
        processed.deleteAll();
    }

    @Test
    @DisplayName("the first delivery runs the action")
    void firstDeliveryProcesses() {
        var counter = new AtomicInteger();
        UUID eventId = UUID.randomUUID();

        boolean ran = transactionTemplate.execute(s ->
                processor.processOnce(GROUP, eventId, counter::incrementAndGet));

        assertThat(ran).isTrue();
        assertThat(counter.get()).isEqualTo(1);
    }

    @Test
    @DisplayName("a redelivery of the same event is suppressed")
    void duplicateDeliveryIsSuppressed() {
        var counter = new AtomicInteger();
        UUID eventId = UUID.randomUUID();

        transactionTemplate.execute(s -> processor.processOnce(GROUP, eventId, counter::incrementAndGet));
        boolean secondRan = transactionTemplate.execute(s ->
                processor.processOnce(GROUP, eventId, counter::incrementAndGet));

        assertThat(secondRan).as("second delivery must be suppressed").isFalse();
        assertThat(counter.get()).as("the side effect must have happened exactly once").isEqualTo(1);
    }

    @Test
    @DisplayName("different consumer groups each process the same event once")
    void deduplicationIsScopedPerConsumerGroup() {
        var counter = new AtomicInteger();
        UUID eventId = UUID.randomUUID();

        transactionTemplate.execute(s -> processor.processOnce("group-a", eventId, counter::incrementAndGet));
        transactionTemplate.execute(s -> processor.processOnce("group-b", eventId, counter::incrementAndGet));

        assertThat(counter.get())
                .as("inventory and payment both legitimately consume the same OrderCreated")
                .isEqualTo(2);
    }

    @Test
    @DisplayName("THE race: 32 threads delivering one event concurrently → the action runs once")
    void concurrentDuplicateDeliveryRunsActionOnce() throws Exception {
        // A check-then-act implementation passes every test above and fails THIS one, because two
        // threads can both see "not processed" before either writes the marker. The unique
        // constraint resolves the race at the storage layer instead.
        UUID eventId = UUID.randomUUID();
        var executions = new AtomicInteger();
        var successfulClaims = new AtomicInteger();

        int threads = 32;
        var startGate = new CountDownLatch(1);
        var finished = new CountDownLatch(threads);

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int i = 0; i < threads; i++) {
                pool.submit(() -> {
                    try {
                        startGate.await();
                        Boolean ran = transactionTemplate.execute(s ->
                                processor.processOnce(GROUP, eventId, executions::incrementAndGet));
                        if (Boolean.TRUE.equals(ran)) {
                            successfulClaims.incrementAndGet();
                        }
                    } catch (Exception e) {
                        // A losing thread may surface the constraint violation as a rolled-back
                        // transaction; that is a correct outcome, not a test failure.
                    } finally {
                        finished.countDown();
                    }
                });
            }
            startGate.countDown();
            assertThat(finished.await(60, TimeUnit.SECONDS)).isTrue();
        }

        assertThat(executions.get())
                .as("the business side effect must have run EXACTLY once across 32 racing threads")
                .isEqualTo(1);
        assertThat(successfulClaims.get()).isEqualTo(1);
    }

    @Test
    @DisplayName("if the action throws, the marker rolls back too, so a retry can still process it")
    void failedActionDoesNotMarkAsProcessed() {
        UUID eventId = UUID.randomUUID();

        // Critical property: marking as processed while the side effect failed would silently
        // DROP the message. Sharing one transaction means the marker dies with the action.
        try {
            transactionTemplate.execute(s -> processor.processOnce(GROUP, eventId, () -> {
                throw new IllegalStateException("handler blew up");
            }));
        } catch (IllegalStateException expected) {
            // intentional
        }

        var counter = new AtomicInteger();
        boolean ranOnRetry = transactionTemplate.execute(s ->
                processor.processOnce(GROUP, eventId, counter::incrementAndGet));

        assertThat(ranOnRetry).as("a retry must be able to process the event").isTrue();
        assertThat(counter.get()).isEqualTo(1);
    }
}
