package com.portfolio.saga.order.saga;

import com.portfolio.saga.common.events.InventoryReleased;
import com.portfolio.saga.common.events.InventoryReservationFailed;
import com.portfolio.saga.common.events.InventoryReserved;
import com.portfolio.saga.common.events.OrderCancelled;
import com.portfolio.saga.common.events.OrderConfirmed;
import com.portfolio.saga.common.events.OrderCreated;
import com.portfolio.saga.common.events.PaymentCaptured;
import com.portfolio.saga.common.events.PaymentFailed;
import com.portfolio.saga.common.events.PaymentRefunded;
import com.portfolio.saga.common.events.ReleaseInventory;
import com.portfolio.saga.common.events.Topics;
import com.portfolio.saga.common.outbox.OutboxWriter;
import com.portfolio.saga.order.domain.Order;
import com.portfolio.saga.order.domain.OrderRepository;
import com.portfolio.saga.order.domain.OrderStatus;
import jakarta.persistence.EntityManager;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Orchestration-based saga.
 *
 * <p><b>Orchestration vs choreography.</b> In choreography each service listens for the previous
 * service's event and decides for itself what to do next. That is less coupled on paper, but the
 * saga's control flow then exists only as an emergent property of who happens to subscribe to what
 * — nobody can read it, and compensation ordering becomes guesswork. Orchestration puts the flow in
 * one readable class and one persisted state column, which is worth the coupling when the flow has
 * compensations. See ARCHITECTURE.md for the full trade-off.
 *
 * <p><b>Step ordering is deliberate.</b> Inventory is reserved <em>before</em> payment is captured,
 * because releasing a reservation is a clean, invisible, always-succeeding compensation, whereas
 * refunding a captured payment is slow, customer-visible, and can itself fail. General rule:
 * <em>order saga steps so the most-likely-to-fail and cheapest-to-undo step runs first.</em>
 *
 * <p>Every method is transactional and every emitted event goes through {@link OutboxWriter}, so
 * the state change and the resulting event commit atomically.
 */
@Service
public class OrderSagaOrchestrator {

    private static final Logger log = LoggerFactory.getLogger(OrderSagaOrchestrator.class);
    private static final String AGGREGATE_TYPE = "Order";

    private final OrderRepository orders;
    private final OutboxWriter outbox;
    private final EntityManager entityManager;

    public OrderSagaOrchestrator(OrderRepository orders, OutboxWriter outbox, EntityManager entityManager) {
        this.orders = orders;
        this.outbox = outbox;
        this.entityManager = entityManager;
    }

    /**
     * Saga step 0 — start.
     *
     * <p>The order row and the {@code OrderCreated} outbox row are written in one transaction. This
     * is the atomicity the whole architecture is built on: it is impossible to end up with an order
     * that exists but was never announced, or an announcement for an order that does not exist.
     */
    @Transactional
    public Order startSaga(String orderId, String customerId, List<Order.Line> lines, String currency) {
        BigDecimal total = lines.stream()
                .map(l -> l.getUnitPrice().multiply(BigDecimal.valueOf(l.getQuantity())))
                .reduce(BigDecimal.ZERO, BigDecimal::add);

        // persist, not save: the id is already set, so save would MERGE, and a second request with
        // the same key could overwrite the first order. persist always inserts, so it fails instead.
        var order = Order.create(orderId, customerId, lines, total, currency);
        entityManager.persist(order);

        outbox.write(AGGREGATE_TYPE, Topics.ORDER_EVENTS, new OrderCreated(
                UUID.randomUUID(),
                orderId,
                Instant.now(),
                customerId,
                lines.stream()
                        .map(l -> new OrderCreated.OrderLine(l.getSku(), l.getQuantity(), l.getUnitPrice()))
                        .toList(),
                total,
                currency));

        log.info("Saga started for order {} totalling {} {}", orderId, total, currency);
        return order;
    }

    /** Saga step 1 succeeded — stock is held, proceed to payment. */
    @Transactional
    public void onInventoryReserved(InventoryReserved event) {
        var order = load(event.aggregateId());

        // Guard against a duplicate or late event that would otherwise throw an illegal transition.
        if (order.isAlreadyAtLeast(OrderStatus.INVENTORY_RESERVED)) {
            log.debug("Order {} already past inventory reservation, ignoring {}",
                    order.getId(), event.eventId());
            return;
        }

        order.markInventoryReserved(event.reservationId());
        // No event emitted: payment-service subscribes to InventoryReserved directly. Re-announcing
        // would add a hop without adding information.
        log.info("Order {} inventory reserved ({})", order.getId(), event.reservationId());
    }

    /**
     * Saga step 1 failed. This is the cheap failure — nothing has been done yet, so there is nothing
     * to compensate and the order goes straight to CANCELLED.
     */
    @Transactional
    public void onInventoryReservationFailed(InventoryReservationFailed event) {
        var order = load(event.aggregateId());
        if (order.getStatus().isTerminal()) {
            return;
        }

        String reason = "Inventory unavailable for SKU " + event.sku() + ": " + event.reason();
        order.markCancelled(reason);
        emitCancelled(order, reason);
        log.info("Order {} cancelled: {}", order.getId(), reason);
    }

    /** Saga step 2 succeeded — both steps done, the saga completes successfully. */
    @Transactional
    public void onPaymentCaptured(PaymentCaptured event) {
        var order = load(event.aggregateId());
        if (order.isAlreadyAtLeast(OrderStatus.CONFIRMED)) {
            return;
        }

        order.markConfirmed(event.paymentId());
        outbox.write(AGGREGATE_TYPE, Topics.ORDER_EVENTS, new OrderConfirmed(
                UUID.randomUUID(), order.getId(), Instant.now(),
                event.paymentId(), order.getReservationId()));

        log.info("Order {} CONFIRMED (payment {})", order.getId(), event.paymentId());
    }

    /**
     * Saga step 2 failed — <b>the case that makes this a saga.</b>
     *
     * <p>Inventory is already held, so the saga cannot simply stop; it must actively undo the
     * completed step. The order enters {@code COMPENSATING} and stays there until the release is
     * confirmed. Jumping straight to {@code CANCELLED} here would be the classic bug: the order
     * would look finished while stock stayed reserved forever.
     */
    @Transactional
    public void onPaymentFailed(PaymentFailed event) {
        var order = load(event.aggregateId());
        if (order.getStatus().isTerminal() || order.getStatus() == OrderStatus.COMPENSATING) {
            return;
        }

        order.beginCompensation("Payment failed: " + event.reason());

        // Emit the compensating COMMAND. Inventory-service acts on it and replies with the
        // InventoryReleased EVENT, which is what actually advances the saga to CANCELLED. Using one
        // type for both would let the saga mark itself cancelled while stock was still held.
        outbox.write(AGGREGATE_TYPE, Topics.ORDER_EVENTS, new ReleaseInventory(
                UUID.randomUUID(), order.getId(), Instant.now(), order.getReservationId()));

        log.warn("Order {} entering compensation, releasing reservation {}",
                order.getId(), order.getReservationId());
    }

    /**
     * Compensation CONFIRMED by inventory-service — the saga may now reach its terminal failure
     * state. Reaching CANCELLED only on this event is what guarantees stock is never left held.
     */
    @Transactional
    public void onInventoryReleased(InventoryReleased event) {
        var order = load(event.aggregateId());
        if (order.getStatus().isTerminal()) {
            return;
        }

        String reason = order.getFailureReason() != null
                ? order.getFailureReason()
                : "Compensated after downstream failure";
        order.markCancelled(reason);
        emitCancelled(order, reason);

        log.info("Order {} CANCELLED after successful compensation", order.getId());
    }

    /**
     * Compensation for the rare case where payment succeeded but the order still could not be
     * fulfilled. Terminal-state handling is deliberately lenient: a refund confirmation may arrive
     * long after the saga finished, and that is not an error.
     */
    @Transactional
    public void onPaymentRefunded(PaymentRefunded event) {
        var order = load(event.aggregateId());
        log.info("Refund {} confirmed for order {} (status {})",
                event.paymentId(), order.getId(), order.getStatus());
    }

    private void emitCancelled(Order order, String reason) {
        outbox.write(AGGREGATE_TYPE, Topics.ORDER_EVENTS, new OrderCancelled(
                UUID.randomUUID(), order.getId(), Instant.now(), reason));
    }

    private Order load(String orderId) {
        return orders.findById(orderId)
                .orElseThrow(() -> new IllegalArgumentException("Unknown order " + orderId));
    }
}
