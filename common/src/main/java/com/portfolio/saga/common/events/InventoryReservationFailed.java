package com.portfolio.saga.common.events;

import java.time.Instant;
import java.util.UUID;

/**
 * Inventory could not be held. This is the <em>first</em> step of the saga, so there is nothing to
 * compensate — the order is simply cancelled. Later failures are more expensive, which is exactly
 * why the cheapest and most likely-to-fail step is ordered first.
 */
public record InventoryReservationFailed(
        UUID eventId,
        String aggregateId,
        Instant occurredAt,
        String sku,
        String reason) implements DomainEvent {
}
