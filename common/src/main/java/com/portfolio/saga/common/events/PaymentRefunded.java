package com.portfolio.saga.common.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Compensating event for a captured payment.
 *
 * <p>Note that this is a <em>refund</em>, not a rollback. Once money has moved, the only way back
 * is a new forward transaction. This is the defining property of a saga: compensation is
 * semantic, not transactional, and it is visible to the customer.
 */
public record PaymentRefunded(
        UUID eventId,
        String aggregateId,
        Instant occurredAt,
        String paymentId,
        BigDecimal amount) implements DomainEvent {
}
