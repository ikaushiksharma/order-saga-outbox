package com.portfolio.saga.payment.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.portfolio.saga.common.events.InventoryReserved;
import com.portfolio.saga.common.outbox.OutboxRepository;
import com.portfolio.saga.payment.domain.Payment;
import com.portfolio.saga.payment.domain.PaymentRepository;
import com.portfolio.saga.payment.domain.PaymentStatus;
import com.portfolio.saga.payment.support.PaymentTestBase;
import java.math.BigDecimal;
import java.time.Instant;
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
 * Payment tests focus on the two things that actually matter in a payments system: never charging
 * twice, and always announcing the outcome — including the unhappy one.
 */
@SpringBootTest
class PaymentServiceTest extends PaymentTestBase {

    @Autowired
    private PaymentService payments;

    @Autowired
    private PaymentRepository repository;

    @Autowired
    private OutboxRepository outbox;

    @BeforeEach
    void cleanSlate() {
        outbox.deleteAllInBatch();
        repository.deleteAllInBatch();
    }

    private static InventoryReserved reserved(String orderId) {
        return new InventoryReserved(UUID.randomUUID(), orderId, Instant.now(), "res-1");
    }

    @Test
    @DisplayName("an approved charge is persisted and announced as PaymentCaptured")
    void capturesAndAnnounces() {
        payments.captureForOrder(reserved("order-1"), "cust-1", new BigDecimal("99.99"), "USD");

        var payment = repository.findByOrderId("order-1").orElseThrow();
        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.CAPTURED);
        assertThat(payment.getAmount()).isEqualByComparingTo("99.99");

        assertThat(outbox.findAll())
                .hasSize(1)
                .allSatisfy(e -> assertThat(e.getEventType()).isEqualTo("PaymentCaptured"));
    }

    @Test
    @DisplayName("a DECLINE is also persisted and announced — silence would hang the saga forever")
    void declineIsAnnouncedNotSwallowed() {
        // Above the configured 10000.00 threshold, so the simulated gateway declines.
        payments.captureForOrder(reserved("order-2"), "cust-1", new BigDecimal("25000.00"), "USD");

        var payment = repository.findByOrderId("order-2").orElseThrow();
        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.DECLINED);
        assertThat(payment.getFailureReason()).contains("exceeds authorisation limit");

        assertThat(outbox.findAll())
                .as("the saga is waiting on this event; not emitting it strands the order with stock held")
                .hasSize(1)
                .allSatisfy(e -> assertThat(e.getEventType()).isEqualTo("PaymentFailed"));
    }

    @Test
    @DisplayName("a replayed capture does not charge the customer twice")
    void captureIsIdempotentPerOrder() {
        payments.captureForOrder(reserved("order-3"), "cust-1", new BigDecimal("50.00"), "USD");
        payments.captureForOrder(reserved("order-3"), "cust-1", new BigDecimal("50.00"), "USD");
        payments.captureForOrder(reserved("order-3"), "cust-1", new BigDecimal("50.00"), "USD");

        assertThat(repository.findAll())
                .as("exactly one payment row for the order")
                .hasSize(1);
        assertThat(outbox.findAll())
                .as("and exactly one PaymentCaptured event")
                .hasSize(1);
    }

    @Test
    @DisplayName("the UNIQUE constraint refuses a second payment even if application logic is bypassed")
    void databaseRefusesDoubleCharge() {
        payments.captureForOrder(reserved("order-4"), "cust-1", new BigDecimal("50.00"), "USD");

        // Deliberately bypassing PaymentService to simulate a bug, a manual replay, or a consumer
        // group reset. Defence in depth: the database must still refuse.
        assertThatThrownBy(() -> repository.saveAndFlush(
                Payment.captured("pay_rogue", "order-4", "cust-1", new BigDecimal("50.00"), "USD")))
                .isInstanceOf(org.springframework.dao.DataIntegrityViolationException.class);
    }

    @Test
    @DisplayName("32 concurrent captures for one order produce exactly one charge")
    void concurrentCapturesChargeOnce() throws Exception {
        int threads = 32;
        var startGate = new CountDownLatch(1);
        var finished = new CountDownLatch(threads);
        var errors = new AtomicInteger();

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int i = 0; i < threads; i++) {
                pool.submit(() -> {
                    try {
                        startGate.await();
                        payments.captureForOrder(reserved("order-race"), "cust-1",
                                new BigDecimal("75.00"), "USD");
                    } catch (Exception e) {
                        errors.incrementAndGet();   // constraint violations are the correct outcome
                    } finally {
                        finished.countDown();
                    }
                });
            }
            startGate.countDown();
            assertThat(finished.await(60, TimeUnit.SECONDS)).isTrue();
        }

        assertThat(repository.findAll())
                .as("the customer must be charged EXACTLY once regardless of concurrency")
                .hasSize(1);
    }

    @Test
    @DisplayName("refund is a forward compensating transaction and is idempotent")
    void refundCompensatesIdempotently() {
        payments.captureForOrder(reserved("order-5"), "cust-1", new BigDecimal("40.00"), "USD");
        outbox.deleteAllInBatch();

        payments.refundForOrder("order-5", "order cancelled downstream");
        payments.refundForOrder("order-5", "duplicate compensation event");

        assertThat(repository.findByOrderId("order-5").orElseThrow().getStatus())
                .isEqualTo(PaymentStatus.REFUNDED);
        assertThat(outbox.findAll())
                .as("exactly one PaymentRefunded -- a second refund would return money twice")
                .hasSize(1)
                .allSatisfy(e -> assertThat(e.getEventType()).isEqualTo("PaymentRefunded"));
    }

    @Test
    @DisplayName("refunding an order with no payment is a safe no-op")
    void refundWithoutPaymentIsNoOp() {
        payments.refundForOrder("order-never-paid", "cancelled");

        assertThat(outbox.findAll()).isEmpty();
    }

    @Test
    @DisplayName("a declined payment cannot be refunded — the money never moved")
    void cannotRefundADecline() {
        payments.captureForOrder(reserved("order-6"), "cust-1", new BigDecimal("30000.00"), "USD");
        var declined = repository.findByOrderId("order-6").orElseThrow();

        assertThatThrownBy(declined::refund)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("DECLINED");
    }
}
