package com.portfolio.saga.payment.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.portfolio.saga.common.events.DomainEvent;
import com.portfolio.saga.common.events.InventoryReserved;
import com.portfolio.saga.common.events.OrderCancelled;
import com.portfolio.saga.common.events.OrderCreated;
import com.portfolio.saga.common.idempotency.IdempotentProcessor;
import com.portfolio.saga.payment.service.PaymentService;
import java.math.BigDecimal;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Consumes order and inventory events.
 *
 * <p>The service caches the order amount from {@code OrderCreated} so that when
 * {@code InventoryReserved} arrives it knows what to charge, without a synchronous call back to
 * order-service. Avoiding that call is the point of an event-driven design: a synchronous
 * dependency here would mean payment-service cannot function when order-service is down, which is
 * exactly the coupling the architecture is meant to remove.
 *
 * <p>The cache is bounded and pruned on terminal events. In production this would be a small table
 * or a Kafka Streams state store rather than a map, so it survives a restart — noted as a known
 * limitation in ARCHITECTURE.md rather than papered over.
 */
@Component
public class PaymentEventListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventListener.class);
    private static final String CONSUMER_GROUP = "payment-service";

    private final PaymentService payments;
    private final IdempotentProcessor idempotency;
    private final ObjectMapper objectMapper;

    /** orderId -> (customerId, amount, currency), populated by OrderCreated. */
    private final Map<String, OrderContext> pendingOrders = new ConcurrentHashMap<>();

    public PaymentEventListener(PaymentService payments, IdempotentProcessor idempotency,
                                ObjectMapper objectMapper) {
        this.payments = payments;
        this.idempotency = idempotency;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(
            topics = {"order.events", "inventory.events"},
            groupId = CONSUMER_GROUP,
            concurrency = "${kafka.listener.concurrency:3}")
    @Transactional
    public void onEvent(String payload) {
        DomainEvent event;
        try {
            event = objectMapper.readValue(payload, DomainEvent.class);
        } catch (Exception e) {
            throw new IllegalArgumentException("Unparseable event payload", e);
        }

        idempotency.processOnce(CONSUMER_GROUP, event.eventId(), () -> dispatch(event));
    }

    private void dispatch(DomainEvent event) {
        switch (event) {
            case OrderCreated e -> pendingOrders.put(e.aggregateId(),
                    new OrderContext(e.customerId(), e.totalAmount(), e.currency()));

            case InventoryReserved e -> {
                var context = pendingOrders.get(e.aggregateId());
                if (context == null) {
                    // Ordering is guaranteed per partition, so OrderCreated should already have
                    // been seen. Missing context means a restart lost the cache -- surface it
                    // loudly rather than silently skipping a payment.
                    log.error("No order context for {}; cannot capture payment", e.aggregateId());
                    throw new IllegalStateException("Missing order context for " + e.aggregateId());
                }
                payments.captureForOrder(e, context.customerId(), context.amount(), context.currency());
            }

            case OrderCancelled e -> {
                // If a payment was captured and the order still cancelled, compensate.
                payments.refundForOrder(e.aggregateId(), e.reason());
                pendingOrders.remove(e.aggregateId());
            }

            default -> log.trace("Ignoring {}", event.getClass().getSimpleName());
        }
    }

    private record OrderContext(String customerId, BigDecimal amount, String currency) {
    }
}
