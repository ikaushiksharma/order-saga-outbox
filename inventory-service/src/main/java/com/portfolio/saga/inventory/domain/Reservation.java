package com.portfolio.saga.inventory.domain;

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
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/** A hold placed on stock for one order. Persisting it is what makes the release idempotent. */
@Entity
@Table(name = "reservation")
public class Reservation {

    @Id
    @Column(name = "id", nullable = false, updatable = false, length = 64)
    private String id;

    @Column(name = "order_id", nullable = false, unique = true, length = 64)
    private String orderId;

    @ElementCollection(fetch = FetchType.EAGER)
    @CollectionTable(name = "reservation_line", joinColumns = @JoinColumn(name = "reservation_id"))
    private List<Line> lines = new ArrayList<>();

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 16)
    private ReservationStatus status = ReservationStatus.HELD;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt = Instant.now();

    protected Reservation() {
    }

    public Reservation(String id, String orderId, List<Line> lines) {
        this.id = id;
        this.orderId = orderId;
        this.lines = new ArrayList<>(lines);
        this.status = ReservationStatus.HELD;
    }

    public void markReleased() {
        this.status = ReservationStatus.RELEASED;
    }

    public void markCommitted() {
        this.status = ReservationStatus.COMMITTED;
    }

    public boolean isHeld() {
        return status == ReservationStatus.HELD;
    }

    public String getId() {
        return id;
    }

    public String getOrderId() {
        return orderId;
    }

    public List<Line> getLines() {
        return List.copyOf(lines);
    }

    public ReservationStatus getStatus() {
        return status;
    }

    public enum ReservationStatus {
        /** Stock is held; the saga may proceed. */
        HELD,
        /** Compensated — stock returned to the available pool. */
        RELEASED,
        /** Order confirmed — the hold became a permanent deduction. */
        COMMITTED
    }

    @Embeddable
    public static class Line {
        @Column(name = "sku", nullable = false, length = 64)
        private String sku;

        @Column(name = "quantity", nullable = false)
        private int quantity;

        protected Line() {
        }

        public Line(String sku, int quantity) {
            this.sku = sku;
            this.quantity = quantity;
        }

        public String getSku() {
            return sku;
        }

        public int getQuantity() {
            return quantity;
        }
    }
}
