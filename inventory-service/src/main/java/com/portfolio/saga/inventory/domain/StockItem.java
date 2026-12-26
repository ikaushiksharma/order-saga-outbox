package com.portfolio.saga.inventory.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

/**
 * Available stock for a SKU.
 *
 * <p>The invariant is simply {@code available >= 0}, but enforcing it correctly under concurrency
 * is the interesting part. Two orders for the last unit must not both succeed, so reservation uses
 * a pessimistic row lock (see {@code StockItemRepository#findBySkuForUpdate}) rather than
 * read-then-write in application code.
 */
@Entity
@Table(name = "stock_item")
public class StockItem {

    @Id
    @Column(name = "sku", nullable = false, updatable = false, length = 64)
    private String sku;

    @Column(name = "available", nullable = false)
    private int available;

    @Column(name = "reserved", nullable = false)
    private int reserved;

    @Version
    @Column(name = "version", nullable = false)
    private long version;

    protected StockItem() {
    }

    public StockItem(String sku, int available) {
        this.sku = sku;
        this.available = available;
        this.reserved = 0;
    }

    public boolean canReserve(int quantity) {
        return available >= quantity;
    }

    /**
     * Moves stock from available to reserved.
     *
     * <p>Reserved units are not deducted outright: they are held. That distinction is what makes
     * the compensation possible — releasing simply moves them back, and reporting stays accurate
     * about what is committed versus what is merely pending.
     */
    public void reserve(int quantity) {
        if (!canReserve(quantity)) {
            throw new InsufficientStockException(sku, quantity, available);
        }
        this.available -= quantity;
        this.reserved += quantity;
    }

    /** Compensating action: return held units to the available pool. */
    public void release(int quantity) {
        int toRelease = Math.min(quantity, reserved);
        this.reserved -= toRelease;
        this.available += toRelease;
    }

    /** Sets the sellable quantity. Stock already held for open orders is not touched. */
    public void restock(int available) {
        this.available = available;
    }

    /** Reservation becomes a permanent deduction once the order is confirmed. */
    public void commit(int quantity) {
        this.reserved -= Math.min(quantity, reserved);
    }

    public String getSku() {
        return sku;
    }

    public int getAvailable() {
        return available;
    }

    public int getReserved() {
        return reserved;
    }
}
