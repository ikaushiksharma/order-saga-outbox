package com.portfolio.saga.common.events;

import java.time.Instant;
import java.util.UUID;

/** Compensating event: a previously successful reservation has been undone. */
public record InventoryReleased(
        UUID eventId,
        String aggregateId,
        Instant occurredAt,
        String reservationId) implements DomainEvent {
}
