package com.portfolio.saga.payment.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.math.BigDecimal;
import java.time.Instant;

/**
 * A payment attempt.
 *
 * <p>{@code orderId} carries a UNIQUE constraint (see the migration). That is the last line of
 * defence against double-charging: even if idempotency were bypassed entirely — a bug, a manual
 * replay, a consumer group reset — the database physically refuses to store a second capture for
 * the same order. When the failure mode is "charged the customer twice", one layer of protection
 * is not enough.
 */
@Entity
@Table(name = "payment")
public class Payment {

    @Id
    @Column(name = "id", nullable = false, updatable = false, length = 64)
    private String id;

    @Column(name = "order_id", nullable = false, unique = true, length = 64)
    private String orderId;

    @Column(name = "customer_id", nullable = false, length = 64)
    private String customerId;

    @Column(name = "amount", nullable = false, precision = 19, scale = 4)
    private BigDecimal amount;

    @Column(name = "currency", nullable = false, length = 3)
    private String currency;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 16)
    private PaymentStatus status;

    @Column(name = "failure_reason", length = 512)
    private String failureReason;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt = Instant.now();

    @Version
    @Column(name = "version", nullable = false)
    private long version;

    protected Payment() {
    }

    public static Payment captured(String id, String orderId, String customerId,
                                   BigDecimal amount, String currency) {
        var p = base(id, orderId, customerId, amount, currency);
        p.status = PaymentStatus.CAPTURED;
        return p;
    }

    public static Payment declined(String id, String orderId, String customerId,
                                   BigDecimal amount, String currency, String reason) {
        var p = base(id, orderId, customerId, amount, currency);
        p.status = PaymentStatus.DECLINED;
        p.failureReason = reason;
        return p;
    }

    private static Payment base(String id, String orderId, String customerId,
                                BigDecimal amount, String currency) {
        var p = new Payment();
        p.id = id;
        p.orderId = orderId;
        p.customerId = customerId;
        p.amount = amount;
        p.currency = currency;
        p.createdAt = Instant.now();
        return p;
    }

    public void refund() {
        if (status != PaymentStatus.CAPTURED) {
            throw new IllegalStateException("Cannot refund payment " + id + " in status " + status);
        }
        this.status = PaymentStatus.REFUNDED;
    }

    public String getId() {
        return id;
    }

    public String getOrderId() {
        return orderId;
    }

    public String getCustomerId() {
        return customerId;
    }

    public BigDecimal getAmount() {
        return amount;
    }

    public String getCurrency() {
        return currency;
    }

    public PaymentStatus getStatus() {
        return status;
    }

    public String getFailureReason() {
        return failureReason;
    }
}
