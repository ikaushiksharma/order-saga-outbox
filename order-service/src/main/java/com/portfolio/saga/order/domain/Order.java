package com.portfolio.saga.order.domain;

import jakarta.persistence.CollectionTable;
import jakarta.persistence.Column;
import jakarta.persistence.ElementCollection;
import jakarta.persistence.Embeddable;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * The order aggregate — and the saga's persistent state.
 *
 * <p>This is a rich domain model, not an anaemic data holder. State transitions are methods on the
 * entity that enforce the state machine, so an invalid transition is impossible regardless of which
 * service class calls it. Encapsulation here is what keeps saga logic correct when it is driven by
 * events arriving in an unpredictable order.
 */
@Entity
@Table(name = "orders")
public class Order {

    @Id
    @Column(name = "id", nullable = false, updatable = false, length = 64)
    private String id;

    @Column(name = "customer_id", nullable = false, length = 64)
    private String customerId;

    @ElementCollection(fetch = FetchType.EAGER)
    @CollectionTable(name = "order_line", joinColumns = @JoinColumn(name = "order_id"))
    private List<Line> lines = new ArrayList<>();

    @Column(name = "total_amount", nullable = false, precision = 19, scale = 4)
    private BigDecimal totalAmount;

    @Column(name = "currency", nullable = false, length = 3)
    private String currency;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 32)
    private OrderStatus status = OrderStatus.PENDING;

    @Column(name = "reservation_id", length = 64)
    private String reservationId;

    @Column(name = "payment_id", length = 64)
    private String paymentId;

    @Column(name = "failure_reason", length = 512)
    private String failureReason;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt = Instant.now();

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt = Instant.now();

    /**
     * Optimistic locking.
     *
     * <p>Genuinely required here, not decorative: two saga events for the same order (say a
     * late-arriving {@code InventoryReserved} and a {@code PaymentFailed}) can be handled by
     * different consumer threads concurrently. Without a version column, the second write silently
     * overwrites the first and the saga state is lost.
     */
    @Version
    @Column(name = "version", nullable = false)
    private long version;

    protected Order() {
    }

    public static Order create(String id, String customerId, List<Line> lines,
                               BigDecimal totalAmount, String currency) {
        var order = new Order();
        order.id = id;
        order.customerId = customerId;
        order.lines = new ArrayList<>(lines);
        order.totalAmount = totalAmount;
        order.currency = currency;
        order.status = OrderStatus.PENDING;
        return order;
    }

    public void markInventoryReserved(String reservationId) {
        transitionTo(OrderStatus.INVENTORY_RESERVED);
        this.reservationId = reservationId;
    }

    public void markConfirmed(String paymentId) {
        transitionTo(OrderStatus.CONFIRMED);
        this.paymentId = paymentId;
    }

    public void beginCompensation(String reason) {
        transitionTo(OrderStatus.COMPENSATING);
        this.failureReason = reason;
    }

    public void markCancelled(String reason) {
        transitionTo(OrderStatus.CANCELLED);
        if (this.failureReason == null) {
            this.failureReason = reason;
        }
    }

    private void transitionTo(OrderStatus target) {
        if (!status.canTransitionTo(target)) {
            throw new IllegalOrderTransitionException(id, status, target);
        }
        this.status = target;
        this.updatedAt = Instant.now();
    }

    /**
     * Lets a handler skip work it has already done.
     *
     * <p>Distinct from message-level deduplication: this catches the case where the <em>same
     * logical outcome</em> arrives via a different event, or where a saga step is legitimately
     * retried after the state has already advanced.
     */
    public boolean isAlreadyAtLeast(OrderStatus target) {
        return this.status == target || this.status.isTerminal();
    }

    public String getId() {
        return id;
    }

    public String getCustomerId() {
        return customerId;
    }

    public List<Line> getLines() {
        return List.copyOf(lines);   // defensive copy: callers must not mutate aggregate internals
    }

    public BigDecimal getTotalAmount() {
        return totalAmount;
    }

    public String getCurrency() {
        return currency;
    }

    public OrderStatus getStatus() {
        return status;
    }

    public String getReservationId() {
        return reservationId;
    }

    public String getPaymentId() {
        return paymentId;
    }

    public String getFailureReason() {
        return failureReason;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public long getVersion() {
        return version;
    }

    @Embeddable
    public static class Line {
        @Column(name = "sku", nullable = false, length = 64)
        private String sku;

        @Column(name = "quantity", nullable = false)
        private int quantity;

        @Column(name = "unit_price", nullable = false, precision = 19, scale = 4)
        private BigDecimal unitPrice;

        protected Line() {
        }

        public Line(String sku, int quantity, BigDecimal unitPrice) {
            this.sku = sku;
            this.quantity = quantity;
            this.unitPrice = unitPrice;
        }

        public String getSku() {
            return sku;
        }

        public int getQuantity() {
            return quantity;
        }

        public BigDecimal getUnitPrice() {
            return unitPrice;
        }
    }
}
