package com.portfolio.saga.common.events;

import java.time.Instant;
import java.util.UUID;

/** Inventory has been held for this order. The saga may now attempt payment. */
public record InventoryReserved(
        UUID eventId,
        String aggregateId,
        Instant occurredAt,
        String reservationId) implements DomainEvent {
}
