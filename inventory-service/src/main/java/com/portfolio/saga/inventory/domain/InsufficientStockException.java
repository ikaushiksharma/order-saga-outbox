package com.portfolio.saga.inventory.domain;

/**
 * Signals a business rejection, not a system fault.
 *
 * <p>The distinction matters for the error handler: this must NOT be retried, because retrying will
 * not conjure stock. It leads to a {@code InventoryReservationFailed} event and a cleanly cancelled
 * saga, which is a correct outcome rather than an error.
 */
public class InsufficientStockException extends RuntimeException {

    private final String sku;

    public InsufficientStockException(String sku, int requested, int available) {
        super("Insufficient stock for " + sku + ": requested " + requested + ", available " + available);
        this.sku = sku;
    }

    public String getSku() {
        return sku;
    }
}
