package com.portfolio.saga.payment.service;

import java.math.BigDecimal;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Stand-in for a real provider (Stripe, Adyen, …).
 *
 * <p>Decline behaviour is driven by the <em>amount</em> rather than by randomness, deliberately: a
 * random gateway makes tests flaky and makes a failing saga impossible to reproduce. A threshold
 * gives an exact, repeatable trigger for the compensation path.
 */
@Component
public class SimulatedPaymentGateway implements PaymentGateway {

    private final BigDecimal declineThreshold;

    public SimulatedPaymentGateway(
            @Value("${payment.decline-above-amount:10000.00}") BigDecimal declineThreshold) {
        this.declineThreshold = declineThreshold;
    }

    @Override
    public Result charge(String orderId, String customerId, BigDecimal amount, String currency) {
        if (amount.compareTo(declineThreshold) > 0) {
            return Result.declined("Amount " + amount + " " + currency + " exceeds authorisation limit");
        }
        return Result.approved("auth_" + UUID.randomUUID().toString().substring(0, 12));
    }
}
