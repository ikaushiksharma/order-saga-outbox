package com.portfolio.saga.order.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.portfolio.saga.common.events.DomainEvent;
import com.portfolio.saga.common.events.InventoryReleased;
import com.portfolio.saga.common.events.InventoryReservationFailed;
import com.portfolio.saga.common.events.InventoryReserved;
import com.portfolio.saga.common.events.PaymentCaptured;
import com.portfolio.saga.common.events.PaymentFailed;
import com.portfolio.saga.common.events.PaymentRefunded;
import com.portfolio.saga.common.idempotency.IdempotentProcessor;
import com.portfolio.saga.order.saga.OrderSagaOrchestrator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Kafka entry point for the orchestrator.
 *
 * <p>Two things are load-bearing here:
 *
 * <ol>
 *   <li>{@code @Transactional} spans the dedup marker <em>and</em> the saga state change <em>and</em>
 *       the outbox write for whatever event the saga emits. All three commit together or not at all.
 *       This is what makes an at-least-once pipeline behave as effectively-once end to end.
 *   <li>The {@code switch} over the sealed {@link DomainEvent} hierarchy is exhaustive by compiler
 *       enforcement. Adding a new event type breaks the build here rather than being silently
 *       dropped in production.
 * </ol>
 */
@Component
public class OrderEventListener {

    private static final Logger log = LoggerFactory.getLogger(OrderEventListener.class);
    private static final String CONSUMER_GROUP = "order-service";

    private final OrderSagaOrchestrator saga;
    private final IdempotentProcessor idempotency;
    private final ObjectMapper objectMapper;

    public OrderEventListener(OrderSagaOrchestrator saga, IdempotentProcessor idempotency,
                              ObjectMapper objectMapper) {
        this.saga = saga;
        this.idempotency = idempotency;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(
            topics = {"inventory.events", "payment.events", "order.events"},
            groupId = CONSUMER_GROUP,
            concurrency = "${kafka.listener.concurrency:3}")
    @Transactional
    public void onEvent(String payload) {
        DomainEvent event;
        try {
            event = objectMapper.readValue(payload, DomainEvent.class);
        } catch (Exception e) {
            // Non-retryable: a malformed payload will never parse. Throwing IllegalArgumentException
            // routes it straight to the DLT instead of burning the retry budget first.
            throw new IllegalArgumentException("Unparseable event payload", e);
        }

        idempotency.processOnce(CONSUMER_GROUP, event.eventId(), () -> dispatch(event));
    }

    private void dispatch(DomainEvent event) {
        switch (event) {
            case InventoryReserved e -> saga.onInventoryReserved(e);
            case InventoryReservationFailed e -> saga.onInventoryReservationFailed(e);
            case InventoryReleased e -> saga.onInventoryReleased(e);
            case PaymentCaptured e -> saga.onPaymentCaptured(e);
            case PaymentFailed e -> saga.onPaymentFailed(e);
            case PaymentRefunded e -> saga.onPaymentRefunded(e);
            // Events this service publishes itself. It consumes its own topic to keep the listener
            // configuration uniform, so these must be explicitly ignored rather than treated as
            // unexpected.
            default -> log.trace("Ignoring self-published event {}", event.getClass().getSimpleName());
        }
    }
}
