package com.portfolio.saga.common.events;

/**
 * Topic names as constants.
 *
 * <p>Topics are split by <em>aggregate</em>, not by event type. All events about an order share one
 * topic and are keyed by order id, which guarantees per-order ordering within a partition. Giving
 * each event type its own topic would destroy that guarantee: {@code PaymentCaptured} on topic A
 * and {@code OrderCreated} on topic B have no relative ordering at all.
 */
public final class Topics {

    public static final String ORDER_EVENTS = "order.events";
    public static final String INVENTORY_EVENTS = "inventory.events";
    public static final String PAYMENT_EVENTS = "payment.events";

    /** Convention: consumers publish unrecoverable records to "<original-topic>.DLT". */
    public static final String DLT_SUFFIX = ".DLT";

    private Topics() {
    }
}
