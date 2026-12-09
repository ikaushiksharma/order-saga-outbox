package com.portfolio.saga.inventory.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.portfolio.saga.common.events.DomainEvent;
import com.portfolio.saga.common.events.ReleaseInventory;
import com.portfolio.saga.common.events.OrderConfirmed;
import com.portfolio.saga.common.events.OrderCreated;
import com.portfolio.saga.common.idempotency.IdempotentProcessor;
import com.portfolio.saga.inventory.service.InventoryService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
public class InventoryEventListener {

    private static final Logger log = LoggerFactory.getLogger(InventoryEventListener.class);
    private static final String CONSUMER_GROUP = "inventory-service";

    private final InventoryService inventory;
    private final IdempotentProcessor idempotency;
    private final ObjectMapper objectMapper;

    public InventoryEventListener(InventoryService inventory, IdempotentProcessor idempotency,
                                  ObjectMapper objectMapper) {
        this.inventory = inventory;
        this.idempotency = idempotency;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(
            topics = {"order.events"},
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
            case OrderCreated e -> inventory.reserve(e);
            // ReleaseInventory is a COMMAND from the orchestrator. This service performs the
            // release and then publishes InventoryReleased (the EVENT) on its own topic. Because
            // the two are distinct types, there is no possibility of the reply being mistaken for
            // another request and looping.
            case ReleaseInventory e -> inventory.release(e.aggregateId(), e.reservationId());
            case OrderConfirmed e -> inventory.commit(e.aggregateId());
            default -> log.trace("Ignoring {}", event.getClass().getSimpleName());
        }
    }

}
