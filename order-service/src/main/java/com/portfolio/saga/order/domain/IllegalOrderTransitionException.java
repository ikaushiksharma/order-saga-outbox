package com.portfolio.saga.order.domain;

/**
 * Thrown when an event would drive the saga into an impossible state.
 *
 * <p>Almost always means a late or duplicate event arrived after the saga had already moved on —
 * which is normal in an at-least-once system. Handlers therefore check {@code isAlreadyAtLeast}
 * before transitioning; reaching this exception indicates a genuine logic error worth investigating,
 * not routine noise.
 */
public class IllegalOrderTransitionException extends RuntimeException {

    public IllegalOrderTransitionException(String orderId, OrderStatus from, OrderStatus to) {
        super("Order " + orderId + " cannot transition from " + from + " to " + to);
    }
}
