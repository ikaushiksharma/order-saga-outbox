package com.portfolio.saga.common.events;

import java.time.Instant;
import java.util.UUID;

/**
 * A <b>command</b>: the orchestrator asking inventory-service to undo a reservation.
 *
 * <p>Deliberately distinct from {@link InventoryReleased}, which is the <b>event</b> inventory-service
 * publishes once the release has actually happened. An earlier version of this design used one type
 * for both, and the ambiguity was real: the orchestrator could not distinguish "I have asked for a
 * release" from "the release is done", so it advanced the saga to CANCELLED while stock was still
 * held, and the two messages could echo each other.
 *
 * <p>The distinction is the standard one — a command is addressed to someone and may be refused; an
 * event is a statement of fact that already happened. Naming them differently makes the saga's
 * control flow readable and its state transitions honest.
 */
public record ReleaseInventory(
        UUID eventId,
        String aggregateId,
        Instant occurredAt,
        String reservationId) implements DomainEvent {
}
