package com.portfolio.saga.inventory.service;

/**
 * The result of a reservation attempt, returned rather than thrown.
 *
 * <p><b>Why not an exception.</b> Running out of stock is an expected business outcome, not a
 * system fault, and throwing it across a Spring transaction boundary actively breaks things:
 *
 * <pre>
 *   &#64;Transactional onEvent()            ← outer transaction
 *       &#64;Transactional reserve()         ← joins the SAME transaction (REQUIRED)
 *           throw InsufficientStockException
 *       catch (InsufficientStockException) { ... }   ← we recover...
 *   commit()  →  UnexpectedRollbackException: transaction marked rollback-only
 * </pre>
 *
 * <p>Spring marks the shared transaction rollback-only the moment a {@code @Transactional} method
 * exits with a runtime exception. Catching it afterwards does <em>not</em> clear that flag, so the
 * commit fails anyway — the recovery code looks correct and silently cannot work. In this system
 * that stalled the whole partition for the full 60s retry budget (head-of-line blocking), which is
 * exactly how one out-of-stock SKU took down the pipeline for every other order.
 *
 * <p>Returning a value keeps the claim, the stock change, and the outcome event in one healthy
 * transaction. Exceptions remain reserved for genuine faults.
 */
public sealed interface ReservationOutcome {

    record Reserved(String reservationId) implements ReservationOutcome {
    }

    record Rejected(String sku, String reason) implements ReservationOutcome {
    }
}
