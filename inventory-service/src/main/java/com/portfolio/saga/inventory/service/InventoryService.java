package com.portfolio.saga.inventory.service;

import com.portfolio.saga.common.events.InventoryReleased;
import com.portfolio.saga.common.events.InventoryReservationFailed;
import com.portfolio.saga.common.events.InventoryReserved;
import com.portfolio.saga.common.events.OrderCreated;
import com.portfolio.saga.common.events.Topics;
import com.portfolio.saga.common.outbox.OutboxWriter;
import com.portfolio.saga.inventory.domain.Reservation;
import com.portfolio.saga.inventory.domain.ReservationRepository;
import com.portfolio.saga.inventory.domain.StockItem;
import com.portfolio.saga.inventory.domain.StockItemRepository;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.TreeMap;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Saga step 1: hold stock.
 *
 * <p>Placed first in the saga because it is both the most likely step to fail (stock runs out far
 * more often than cards decline) and the cheapest to undo (releasing a hold is invisible to the
 * customer and cannot itself fail).
 */
@Service
public class InventoryService {

    private static final Logger log = LoggerFactory.getLogger(InventoryService.class);
    private static final String AGGREGATE_TYPE = "Inventory";

    private final StockItemRepository stock;
    private final ReservationRepository reservations;
    private final OutboxWriter outbox;

    public InventoryService(StockItemRepository stock, ReservationRepository reservations,
                            OutboxWriter outbox) {
        this.stock = stock;
        this.reservations = reservations;
        this.outbox = outbox;
    }

    /**
     * Attempts to hold every line of the order, all-or-nothing.
     *
     * <p><b>Validate-then-mutate.</b> All rows are locked first, every line is checked, and only
     * then is any stock moved. A check-as-you-go loop would mutate earlier lines before discovering
     * that a later one cannot be satisfied, relying on a transaction rollback to undo them — which
     * both couples correctness to transaction semantics and poisons the caller's transaction (see
     * {@link ReservationOutcome}). Here a rejected order simply never touches stock at all.
     *
     * <p><b>Deadlock avoidance.</b> SKUs are locked in a deterministic (sorted) order. Two
     * concurrent orders for {A, B} and {B, A} would otherwise each hold one row and wait for the
     * other — a textbook lock-ordering deadlock that appears only under concurrency and is
     * miserable to diagnose. Sorting makes it structurally impossible.
     */
    @Transactional
    public ReservationOutcome reserve(OrderCreated order) {
        String orderId = order.aggregateId();

        // Business idempotency: a replay must not double-hold stock.
        var existing = reservations.findByOrderId(orderId).orElse(null);
        if (existing != null) {
            log.info("Reservation {} already exists for order {}", existing.getId(), orderId);
            if (existing.isHeld()) {
                emitReserved(orderId, existing.getId());
            }
            return new ReservationOutcome.Reserved(existing.getId());
        }

        // One entry per SKU, sorted. An order may list the same SKU twice; validating those lines
        // separately would let each pass on its own and then fail half-way through phase 2.
        var quantityBySku = new TreeMap<String, Integer>();
        order.lines().forEach(line -> quantityBySku.merge(line.sku(), line.quantity(), Math::addExact));

        // Phase 1 -- lock every row (in a deadlock-safe order) and validate. No mutation yet.
        var locked = new ArrayList<StockItem>(quantityBySku.size());
        for (var line : quantityBySku.entrySet()) {
            StockItem item = stock.findBySkuForUpdate(line.getKey()).orElse(null);
            if (item == null) {
                return reject(orderId, line.getKey(), "Unknown SKU " + line.getKey());
            }
            if (!item.canReserve(line.getValue())) {
                return reject(orderId, line.getKey(),
                        "Insufficient stock for " + line.getKey() + ": requested " + line.getValue()
                                + ", available " + item.getAvailable());
            }
            locked.add(item);
        }

        // Phase 2 -- every line is known to be satisfiable, so this cannot fail part-way.
        var heldLines = new ArrayList<Reservation.Line>(locked.size());
        for (StockItem item : locked) {
            int quantity = quantityBySku.get(item.getSku());
            item.reserve(quantity);
            heldLines.add(new Reservation.Line(item.getSku(), quantity));
        }

        String reservationId = "res_" + UUID.randomUUID().toString().substring(0, 16);
        reservations.save(new Reservation(reservationId, orderId, heldLines));
        emitReserved(orderId, reservationId);

        log.info("Reserved {} lines for order {} ({})", heldLines.size(), orderId, reservationId);
        return new ReservationOutcome.Reserved(reservationId);
    }

    /**
     * Records the rejection in the SAME transaction as the idempotency claim.
     *
     * <p>No {@code REQUIRES_NEW} is needed because nothing was mutated — the validate-then-mutate
     * split means a rejection never leaves partial state to undo. The saga therefore always
     * receives its failure event, and the consumer transaction commits cleanly.
     */
    private ReservationOutcome reject(String orderId, String sku, String reason) {
        outbox.write(AGGREGATE_TYPE, Topics.INVENTORY_EVENTS, new InventoryReservationFailed(
                UUID.randomUUID(), orderId, Instant.now(), sku, reason));
        log.warn("Reservation rejected for order {}: {}", orderId, reason);
        return new ReservationOutcome.Rejected(sku, reason);
    }

    /**
     * Compensating action: return held stock.
     *
     * <p>Idempotent by state check — a reservation that is already RELEASED is a no-op, so a
     * duplicate compensation event cannot inflate stock levels. Getting this wrong is how an
     * at-least-once system ends up selling inventory it does not have.
     */
    @Transactional
    public void release(String orderId, String reservationId) {
        var reservation = reservations.findByOrderId(orderId).orElse(null);
        if (reservation == null) {
            log.info("No reservation to release for order {}", orderId);
            return;
        }
        if (!reservation.isHeld()) {
            log.debug("Reservation {} already {}, nothing to release",
                    reservation.getId(), reservation.getStatus());
            return;
        }

        for (var line : reservation.getLines().stream()
                .sorted(Comparator.comparing(Reservation.Line::getSku))
                .toList()) {
            stock.findBySkuForUpdate(line.getSku()).ifPresent(item -> item.release(line.getQuantity()));
        }
        reservation.markReleased();

        outbox.write(AGGREGATE_TYPE, Topics.INVENTORY_EVENTS, new InventoryReleased(
                UUID.randomUUID(), orderId, Instant.now(), reservation.getId()));

        log.info("Released reservation {} for order {}", reservation.getId(), orderId);
    }

    /** Order confirmed: the hold becomes a permanent deduction. */
    @Transactional
    public void commit(String orderId) {
        var reservation = reservations.findByOrderId(orderId).orElse(null);
        if (reservation == null || !reservation.isHeld()) {
            return;
        }
        // Same lock order as reserve() and release(), so they cannot deadlock each other.
        for (var line : reservation.getLines().stream()
                .sorted(Comparator.comparing(Reservation.Line::getSku))
                .toList()) {
            stock.findBySkuForUpdate(line.getSku()).ifPresent(item -> item.commit(line.getQuantity()));
        }
        reservation.markCommitted();
        log.info("Committed reservation {} for order {}", reservation.getId(), orderId);
    }

    private void emitReserved(String orderId, String reservationId) {
        outbox.write(AGGREGATE_TYPE, Topics.INVENTORY_EVENTS, new InventoryReserved(
                UUID.randomUUID(), orderId, Instant.now(), reservationId));
    }

    @Transactional
    public StockItem upsertStock(String sku, int quantity) {
        var existing = stock.findBySkuForUpdate(sku);
        existing.ifPresent(item -> item.restock(quantity));
        return existing.orElseGet(() -> stock.save(new StockItem(sku, quantity)));
    }
}
