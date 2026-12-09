package com.portfolio.saga.order.domain;

import java.util.Set;

/**
 * Saga state machine.
 *
 * <p>Legal transitions are declared on the enum itself rather than scattered through service code.
 * This makes the state machine a single readable artefact and turns an illegal transition into a
 * caught error at the boundary instead of a corrupt row discovered weeks later.
 *
 * <pre>
 *   PENDING ──reserve ok──► INVENTORY_RESERVED ──payment ok──► CONFIRMED   (terminal, success)
 *      │                            │
 *      │ reserve failed             │ payment failed
 *      ▼                            ▼
 *   CANCELLED  ◄────────── COMPENSATING ──release ok──► CANCELLED  (terminal, failure)
 * </pre>
 */
public enum OrderStatus {

    /** Order accepted, inventory not yet held. */
    PENDING,

    /** Stock is held. Payment may now be attempted. */
    INVENTORY_RESERVED,

    /** A downstream step failed after inventory was held; compensations are in flight. */
    COMPENSATING,

    /** Terminal success. */
    CONFIRMED,

    /** Terminal failure, reached only after every compensation has completed. */
    CANCELLED;

    private static final java.util.Map<OrderStatus, Set<OrderStatus>> ALLOWED = java.util.Map.of(
            PENDING,            Set.of(INVENTORY_RESERVED, CANCELLED),
            INVENTORY_RESERVED, Set.of(CONFIRMED, COMPENSATING),
            COMPENSATING,       Set.of(CANCELLED),
            CONFIRMED,          Set.of(),      // terminal
            CANCELLED,          Set.of());     // terminal

    public boolean canTransitionTo(OrderStatus target) {
        return ALLOWED.get(this).contains(target);
    }

    public boolean isTerminal() {
        return this == CONFIRMED || this == CANCELLED;
    }
}
