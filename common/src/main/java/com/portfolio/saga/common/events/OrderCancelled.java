package com.portfolio.saga.common.events;

import java.time.Instant;
import java.util.UUID;

/** Terminal failure state of the saga, reached after all compensations have completed. */
public record OrderCancelled(
        UUID eventId,
        String aggregateId,
        Instant occurredAt,
        String reason) implements DomainEvent {
}
