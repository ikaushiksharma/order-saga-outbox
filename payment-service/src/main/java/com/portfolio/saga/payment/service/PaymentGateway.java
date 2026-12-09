package com.portfolio.saga.payment.service;

import java.math.BigDecimal;

/**
 * Boundary to the external payment provider.
 *
 * <p>Extracted behind an interface so tests can deterministically drive both outcomes. The
 * compensation path is only reachable when payment fails, and a test that cannot force a failure
 * cannot exercise the most important half of a saga.
 */
public interface PaymentGateway {

    Result charge(String orderId, String customerId, BigDecimal amount, String currency);

    /**
     * @param authorizationCode provider-side reference; null when declined
     */
    record Result(boolean approved, String authorizationCode, String declineReason) {

        public static Result approved(String authorizationCode) {
            return new Result(true, authorizationCode, null);
        }

        public static Result declined(String reason) {
            return new Result(false, null, reason);
        }
    }
}
