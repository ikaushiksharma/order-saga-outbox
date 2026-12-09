package com.portfolio.saga.common.events;

import java.time.Instant;
import java.util.UUID;

/** Terminal success state of the saga. */
public record OrderConfirmed(
        UUID eventId,
        String aggregateId,
        Instant occurredAt,
        String paymentId,
        String reservationId) implements DomainEvent {
}
