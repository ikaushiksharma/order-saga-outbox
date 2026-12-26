package com.portfolio.saga.inventory.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.portfolio.saga.common.events.OrderCreated;
import com.portfolio.saga.common.outbox.OutboxRepository;
import com.portfolio.saga.inventory.domain.ReservationRepository;
import com.portfolio.saga.inventory.domain.StockItem;
import com.portfolio.saga.inventory.domain.StockItemRepository;
import com.portfolio.saga.inventory.support.InventoryTestBase;
import java.math.BigDecimal;
import java.time.Instant;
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
 * Overselling is the single most expensive bug an inventory service can have, so it gets a
 * dedicated concurrency test rather than being assumed correct.
 */
@SpringBootTest
class InventoryConcurrencyTest extends InventoryTestBase {

    @Autowired
    private InventoryService inventory;

    @Autowired
    private StockItemRepository stock;

    @Autowired
    private ReservationRepository reservations;

    @Autowired
    private OutboxRepository outbox;

    @BeforeEach
    void cleanSlate() {
        outbox.deleteAllInBatch();
        reservations.deleteAllInBatch();
        stock.deleteAllInBatch();
    }

    private static OrderCreated order(String orderId, String sku, int qty) {
        return new OrderCreated(
                UUID.randomUUID(), orderId, Instant.now(), "cust-1",
                List.of(new OrderCreated.OrderLine(sku, qty, new BigDecimal("10.00"))),
                new BigDecimal("10.00"), "USD");
    }

    @Test
    @DisplayName("reserving moves units from available to reserved, it does not delete them")
    void reserveHoldsRatherThanDeducts() {
        stock.save(new StockItem("SKU-A", 10));

        inventory.reserve(order("order-1", "SKU-A", 3));

        var item = stock.findById("SKU-A").orElseThrow();
        assertThat(item.getAvailable()).isEqualTo(7);
        assertThat(item.getReserved())
                .as("held units must remain visible as reserved, which is what makes release possible")
                .isEqualTo(3);
    }

    @Test
    @DisplayName("an order listing one SKU twice is judged on the combined quantity")
    void duplicateSkuLinesAreCombined() {
        stock.save(new StockItem("SKU-A", 5));
        var line = new OrderCreated.OrderLine("SKU-A", 3, new BigDecimal("10.00"));
        var order = new OrderCreated(UUID.randomUUID(), "order-dup", Instant.now(), "cust-1",
                List.of(line, line), new BigDecimal("60.00"), "USD");

        assertThat(inventory.reserve(order)).isInstanceOf(ReservationOutcome.Rejected.class);
        assertThat(stock.findById("SKU-A").orElseThrow().getAvailable()).isEqualTo(5);
    }

    @Test
    @DisplayName("restocking an existing SKU updates it and keeps held units")
    void restockKeepsReservations() {
        inventory.upsertStock("SKU-A", 10);
        inventory.reserve(order("order-1", "SKU-A", 3));

        inventory.upsertStock("SKU-A", 50);

        var item = stock.findById("SKU-A").orElseThrow();
        assertThat(item.getAvailable()).isEqualTo(50);
        assertThat(item.getReserved()).isEqualTo(3);
    }

    @Test
    @DisplayName("THE oversell test: 20 concurrent orders for 5 units → exactly 5 succeed")
    void concurrentOrdersCannotOversell() throws Exception {
        stock.save(new StockItem("SCARCE", 5));

        int attempts = 20;
        var succeeded = new AtomicInteger();
        var rejected = new AtomicInteger();
        var startGate = new CountDownLatch(1);
        var finished = new CountDownLatch(attempts);

        try (ExecutorService pool = Executors.newFixedThreadPool(attempts)) {
            for (int i = 0; i < attempts; i++) {
                final String orderId = "order-" + i;
                pool.submit(() -> {
                    try {
                        startGate.await();
                        var outcome = inventory.reserve(order(orderId, "SCARCE", 1));
                        if (outcome instanceof ReservationOutcome.Reserved) {
                            succeeded.incrementAndGet();
                        } else {
                            rejected.incrementAndGet();
                        }
                    } catch (Exception e) {
                        // Lock contention may surface as a transient failure; count it as rejected
                        // rather than as a success, which is the conservative direction.
                        rejected.incrementAndGet();
                    } finally {
                        finished.countDown();
                    }
                });
            }
            startGate.countDown();
            assertThat(finished.await(60, TimeUnit.SECONDS)).isTrue();
        }

        var item = stock.findById("SCARCE").orElseThrow();

        assertThat(succeeded.get())
                .as("EXACTLY 5 reservations -- one more would be stock we cannot ship")
                .isEqualTo(5);
        assertThat(item.getAvailable()).isZero();
        assertThat(item.getReserved()).isEqualTo(5);
        assertThat(succeeded.get() + rejected.get()).isEqualTo(attempts);
    }

    @Test
    @DisplayName("a multi-line order is all-or-nothing — no partial holds survive a failure")
    void multiLineReservationIsAtomic() {
        stock.save(new StockItem("PLENTY", 100));
        stock.save(new StockItem("SCARCE", 1));

        var multiLine = new OrderCreated(
                UUID.randomUUID(), "order-multi", Instant.now(), "cust-1",
                List.of(new OrderCreated.OrderLine("PLENTY", 5, new BigDecimal("10.00")),
                        new OrderCreated.OrderLine("SCARCE", 10, new BigDecimal("10.00"))),
                new BigDecimal("150.00"), "USD");

        var outcome = inventory.reserve(multiLine);

        assertThat(outcome).isInstanceOf(ReservationOutcome.Rejected.class);
        assertThat(((ReservationOutcome.Rejected) outcome).sku()).isEqualTo("SCARCE");
        assertThat(stock.findById("PLENTY").orElseThrow().getReserved())
                .as("validate-then-mutate means the satisfiable line was never touched at all")
                .isZero();
        assertThat(stock.findById("PLENTY").orElseThrow().getAvailable()).isEqualTo(100);
    }

    @Test
    @DisplayName("releasing returns stock and is idempotent under duplicate compensation events")
    void releaseIsIdempotent() {
        stock.save(new StockItem("SKU-B", 10));
        inventory.reserve(order("order-r", "SKU-B", 4));
        assertThat(stock.findById("SKU-B").orElseThrow().getAvailable()).isEqualTo(6);

        String reservationId = reservations.findByOrderId("order-r").orElseThrow().getId();

        inventory.release("order-r", reservationId);
        inventory.release("order-r", reservationId);   // duplicate compensation event
        inventory.release("order-r", reservationId);   // and another

        var item = stock.findById("SKU-B").orElseThrow();
        assertThat(item.getAvailable())
                .as("stock must return to 10 exactly -- repeated releases must not inflate it")
                .isEqualTo(10);
        assertThat(item.getReserved()).isZero();
    }

    @Test
    @DisplayName("a duplicate reservation for the same order does not double-hold stock")
    void reserveIsIdempotentPerOrder() {
        stock.save(new StockItem("SKU-C", 10));

        inventory.reserve(order("order-dup", "SKU-C", 3));
        inventory.reserve(order("order-dup", "SKU-C", 3));   // replayed OrderCreated

        assertThat(stock.findById("SKU-C").orElseThrow().getAvailable())
                .as("a replay must not consume stock twice")
                .isEqualTo(7);
        assertThat(reservations.findAll()).hasSize(1);
    }

    @Test
    @DisplayName("committing turns a hold into a permanent deduction")
    void commitFinalisesTheDeduction() {
        stock.save(new StockItem("SKU-D", 10));
        inventory.reserve(order("order-c", "SKU-D", 4));

        inventory.commit("order-c");

        var item = stock.findById("SKU-D").orElseThrow();
        assertThat(item.getAvailable()).isEqualTo(6);
        assertThat(item.getReserved()).as("the hold is consumed, not returned").isZero();

        // A late compensation after commit must not resurrect the stock.
        inventory.release("order-c", reservations.findByOrderId("order-c").orElseThrow().getId());
        assertThat(stock.findById("SKU-D").orElseThrow().getAvailable())
                .as("a released-after-commit event must be a no-op")
                .isEqualTo(6);
    }

    @Test
    @DisplayName("an unknown SKU is a business rejection, not a crash")
    void unknownSkuIsRejectedCleanly() {
        var outcome = inventory.reserve(order("order-x", "DOES-NOT-EXIST", 1));

        assertThat(outcome)
                .as("a business rejection is a return value, not an exception that poisons the transaction")
                .isInstanceOf(ReservationOutcome.Rejected.class);
    }
}
