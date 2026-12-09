package com.portfolio.saga.common.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Starts the saga.
 *
 * <p>Money is {@link BigDecimal}, never {@code double}. Binary floating point cannot represent 0.10
 * exactly, so {@code 0.1 + 0.2 != 0.3} — an error that compounds across a ledger and is the classic
 * way a payments system quietly loses cents.
 */
public record OrderCreated(
        UUID eventId,
        String aggregateId,
        Instant occurredAt,
        String customerId,
        List<OrderLine> lines,
        BigDecimal totalAmount,
        String currency) implements DomainEvent {

    public record OrderLine(String sku, int quantity, BigDecimal unitPrice) {
    }
}
