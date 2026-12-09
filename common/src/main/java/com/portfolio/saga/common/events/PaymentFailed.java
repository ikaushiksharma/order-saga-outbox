package com.portfolio.saga.common.events;

import java.time.Instant;
import java.util.UUID;

/**
 * Payment declined. Inventory was already reserved by this point, so the saga must compensate by
 * releasing it — the case that makes this a saga rather than a pipeline.
 */
public record PaymentFailed(
        UUID eventId,
        String aggregateId,
        Instant occurredAt,
        String reason) implements DomainEvent {
}
