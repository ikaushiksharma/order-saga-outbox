package com.portfolio.saga.payment.service;

import com.portfolio.saga.common.events.InventoryReserved;
import com.portfolio.saga.common.events.PaymentCaptured;
import com.portfolio.saga.common.events.PaymentFailed;
import com.portfolio.saga.common.events.PaymentRefunded;
import com.portfolio.saga.common.events.Topics;
import com.portfolio.saga.common.outbox.OutboxWriter;
import com.portfolio.saga.payment.domain.Payment;
import com.portfolio.saga.payment.domain.PaymentRepository;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Saga step 2: capture funds.
 *
 * <p>Both outcomes — captured and failed — are recorded and announced. Announcing only success
 * would leave the saga hanging forever on a decline, which is one of the most common ways a
 * home-grown saga quietly breaks: the unhappy path emits nothing and the order sits in
 * {@code INVENTORY_RESERVED} indefinitely with stock held.
 */
@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);
    private static final String AGGREGATE_TYPE = "Payment";

    private final PaymentRepository payments;
    private final PaymentGateway gateway;
    private final OutboxWriter outbox;

    public PaymentService(PaymentRepository payments, PaymentGateway gateway, OutboxWriter outbox) {
        this.payments = payments;
        this.gateway = gateway;
        this.outbox = outbox;
    }

    /**
     * Triggered by {@code InventoryReserved}.
     *
     * <p>The amount is looked up from the reservation context rather than trusted from the message,
     * in a production system. Here the orchestrator supplies it, and the business guard below
     * ensures we never charge twice for one order.
     */
    @Transactional
    public void captureForOrder(InventoryReserved trigger, String customerId,
                                BigDecimal amount, String currency) {
        String orderId = trigger.aggregateId();

        // Business-level idempotency, distinct from message-level dedup. Message dedup protects
        // against the SAME event arriving twice; this protects against a DIFFERENT event (or a
        // manual replay) trying to charge an order that already has a payment.
        if (payments.existsByOrderId(orderId)) {
            log.info("Payment already exists for order {}, skipping capture", orderId);
            return;
        }

        String paymentId = "pay_" + UUID.randomUUID().toString().substring(0, 16);
        var result = gateway.charge(orderId, customerId, amount, currency);

        if (result.approved()) {
            payments.save(Payment.captured(paymentId, orderId, customerId, amount, currency));
            outbox.write(AGGREGATE_TYPE, Topics.PAYMENT_EVENTS, new PaymentCaptured(
                    UUID.randomUUID(), orderId, Instant.now(), paymentId, amount, currency));
            log.info("Captured {} {} for order {} ({})", amount, currency, orderId, paymentId);
        } else {
            // Persisted even though it failed: an audit trail of declines is a hard requirement in
            // payments, and it makes the decline reason available for support without log-diving.
            payments.save(Payment.declined(paymentId, orderId, customerId, amount, currency,
                    result.declineReason()));
            outbox.write(AGGREGATE_TYPE, Topics.PAYMENT_EVENTS, new PaymentFailed(
                    UUID.randomUUID(), orderId, Instant.now(), result.declineReason()));
            log.warn("Declined payment for order {}: {}", orderId, result.declineReason());
        }
    }

    /**
     * Compensating action for a captured payment.
     *
     * <p>A refund is a new forward transaction, not a rollback — the money genuinely moved and must
     * genuinely move back. This asymmetry is why the saga reserves inventory before charging: the
     * cheap, invisible compensation is placed where it is most likely to be needed.
     */
    @Transactional
    public void refundForOrder(String orderId, String reason) {
        var payment = payments.findByOrderId(orderId).orElse(null);
        if (payment == null) {
            log.info("No payment to refund for order {}", orderId);
            return;
        }
        // Only a CAPTURED payment can be refunded. This guard matters because OrderCancelled is
        // emitted for BOTH failure modes: an order cancelled because payment was declined has a
        // DECLINED payment row, and no money ever moved. Calling refund() on it throws, which rolls
        // back the consumer transaction and eventually dead-letters a message that was never
        // actionable. Caught by SagaEndToEndTest#paymentFailureTriggersCompensation.
        if (payment.getStatus() != com.portfolio.saga.payment.domain.PaymentStatus.CAPTURED) {
            log.debug("Payment {} is {}, nothing to refund", payment.getId(), payment.getStatus());
            return;
        }

        payment.refund();
        outbox.write(AGGREGATE_TYPE, Topics.PAYMENT_EVENTS, new PaymentRefunded(
                UUID.randomUUID(), orderId, Instant.now(), payment.getId(), payment.getAmount()));
        log.info("Refunded payment {} for order {}: {}", payment.getId(), orderId, reason);
    }
}
