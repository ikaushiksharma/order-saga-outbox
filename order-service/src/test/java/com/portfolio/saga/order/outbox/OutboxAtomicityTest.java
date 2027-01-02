package com.portfolio.saga.order.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.portfolio.saga.common.outbox.OutboxRepository;
import com.portfolio.saga.common.outbox.OutboxStatus;
import com.portfolio.saga.order.domain.Order;
import com.portfolio.saga.order.domain.OrderRepository;
import com.portfolio.saga.order.saga.OrderSagaOrchestrator;
import com.portfolio.saga.order.support.IntegrationTestBase;
import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Proves the central claim of the transactional outbox pattern: the business write and the event
 * cannot diverge.
 *
 * <p>This is the test that makes the whole architecture credible. Without it, "we use the outbox
 * pattern" is an assertion; with it, it is a demonstrated property.
 */
@SpringBootTest
class OutboxAtomicityTest extends IntegrationTestBase {

    @Autowired
    private OrderSagaOrchestrator saga;

    @Autowired
    private OrderRepository orders;

    @Autowired
    private OutboxRepository outbox;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @Autowired
    private com.portfolio.saga.common.outbox.OutboxWriter outboxWriter;

    @BeforeEach
    void cleanSlate() {
        // deleteAllInBatch: a single bulk DELETE that skips Hibernate's per-row @Version check.
        // deleteAll() loads each entity and deletes it with a version predicate, which fails if
        // anything else touched the row -- unnecessary risk for teardown.
        outbox.deleteAllInBatch();
        orders.deleteAllInBatch();
    }

    private static List<Order.Line> lines() {
        return List.of(new Order.Line("SKU-1", 2, new BigDecimal("25.00")));
    }

    @Test
    @DisplayName("committing an order also commits its event — one transaction, both rows")
    void orderAndEventCommitTogether() {
        String orderId = UUID.randomUUID().toString();

        saga.startSaga(orderId, "cust-1", lines(), "USD");

        assertThat(orders.findById(orderId)).isPresent();
        assertThat(outbox.findAll())
                .as("the OrderCreated event must exist alongside the order")
                .hasSize(1)
                .allSatisfy(e -> {
                    assertThat(e.getAggregateId()).isEqualTo(orderId);
                    assertThat(e.getEventType()).isEqualTo("OrderCreated");
                    assertThat(e.getStatus()).isEqualTo(OutboxStatus.PENDING);
                });
    }

    @Test
    @DisplayName("rolling back the business transaction also discards the event — no phantom events")
    void rollbackDiscardsBothRows() {
        String orderId = UUID.randomUUID().toString();

        // Force a rollback AFTER the saga has written both rows. Without a shared transaction the
        // outbox row would survive and we would publish an event for an order that does not exist.
        assertThatThrownBy(() -> transactionTemplate.execute(status -> {
            saga.startSaga(orderId, "cust-1", lines(), "USD");
            throw new RuntimeException("simulated failure after both writes");
        })).hasMessageContaining("simulated failure");

        assertThat(orders.findById(orderId))
                .as("order must not exist")
                .isEmpty();
        assertThat(outbox.findAll())
                .as("and neither must its event — a phantom event would strand a saga forever")
                .isEmpty();
    }

    @Test
    @DisplayName("starting a second order with the same id fails and leaves the first one untouched")
    void sameIdNeverOverwrites() {
        String orderId = UUID.randomUUID().toString();
        saga.startSaga(orderId, "cust-1", lines(), "USD");

        assertThatThrownBy(() -> saga.startSaga(orderId, "cust-2", lines(), "USD"))
                .isInstanceOf(DataIntegrityViolationException.class);

        assertThat(orders.findById(orderId).orElseThrow().getCustomerId()).isEqualTo("cust-1");
        assertThat(outbox.findAll()).as("the saga is announced once").hasSize(1);
    }

    @Test
    @DisplayName("writing to the outbox outside a transaction is REFUSED, not silently allowed")
    void outboxWriteRequiresAnActiveTransaction() {
        var event = new com.portfolio.saga.common.events.OrderCreated(
                UUID.randomUUID(), "order-x", java.time.Instant.now(), "cust-1",
                List.of(), new BigDecimal("10.00"), "USD");

        // Propagation.MANDATORY. If a stray caller could write here without a transaction, the
        // outbox row would commit independently of the business data and the pattern's entire
        // guarantee would be void -- silently, and only under failure.
        assertThatThrownBy(() -> outboxWriter.write("Order", "order.events", event))
                .isInstanceOf(org.springframework.transaction.IllegalTransactionStateException.class)
                .hasMessageContaining("No existing transaction");

        assertThat(outbox.findAll()).isEmpty();
    }

    @Test
    @DisplayName("the event id is stable, so a redelivery is detectable downstream")
    void eventIdIsStableAndUnique() {
        String orderA = UUID.randomUUID().toString();
        String orderB = UUID.randomUUID().toString();

        saga.startSaga(orderA, "cust-1", lines(), "USD");
        saga.startSaga(orderB, "cust-2", lines(), "USD");

        var entries = outbox.findAll();
        assertThat(entries).hasSize(2);
        assertThat(entries.stream().map(e -> e.getEventId()).distinct())
                .as("each event gets its own id; dedup downstream depends on it")
                .hasSize(2);
    }

    @Test
    @DisplayName("the payload is the full serialised event, not a reference to be looked up later")
    void payloadIsSelfContained() {
        String orderId = UUID.randomUUID().toString();
        saga.startSaga(orderId, "cust-99", lines(), "EUR");

        var entry = outbox.findAll().getFirst();

        assertThat(entry.getPayload())
                .as("consumers must not need a callback to the producer to understand the event")
                .contains("cust-99")
                .contains("SKU-1")
                .contains("EUR")
                .contains("\"type\":\"OrderCreated\"");
        assertThat(entry.getAggregateId())
                .as("aggregate id becomes the Kafka partition key, preserving per-order ordering")
                .isEqualTo(orderId);
    }
}
