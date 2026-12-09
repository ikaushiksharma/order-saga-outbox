package com.portfolio.saga.common.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Funds captured. The saga can now confirm the order. */
public record PaymentCaptured(
        UUID eventId,
        String aggregateId,
        Instant occurredAt,
        String paymentId,
        BigDecimal amount,
        String currency) implements DomainEvent {
}
