package com.portfolio.saga.common.events;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.time.Instant;
import java.util.UUID;

/**
 * Root of the event contract shared by every service in the pipeline.
 *
 * <p>Modelled as a {@code sealed interface}: the set of events that can cross a service boundary is
 * a closed, deliberately-versioned contract, not something any class may join by accident. The
 * payoff is exhaustive {@code switch} at every consumer — adding a new event becomes a compile
 * error in each handler that must decide what to do with it, rather than a message that is silently
 * ignored in production.
 *
 * <p>Jackson polymorphic typing is declared explicitly with a {@code type} discriminator rather
 * than using {@code @JsonTypeInfo(use = CLASS)}. Serialising Java class names into a message on the
 * wire is both a deserialisation-gadget security risk and a refactoring landmine: renaming a class
 * would break every message already sitting in the topic.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, include = JsonTypeInfo.As.PROPERTY, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = OrderCreated.class, name = "OrderCreated"),
        @JsonSubTypes.Type(value = InventoryReserved.class, name = "InventoryReserved"),
        @JsonSubTypes.Type(value = InventoryReservationFailed.class, name = "InventoryReservationFailed"),
        @JsonSubTypes.Type(value = InventoryReleased.class, name = "InventoryReleased"),
        @JsonSubTypes.Type(value = ReleaseInventory.class, name = "ReleaseInventory"),
        @JsonSubTypes.Type(value = PaymentCaptured.class, name = "PaymentCaptured"),
        @JsonSubTypes.Type(value = PaymentFailed.class, name = "PaymentFailed"),
        @JsonSubTypes.Type(value = PaymentRefunded.class, name = "PaymentRefunded"),
        @JsonSubTypes.Type(value = OrderConfirmed.class, name = "OrderConfirmed"),
        @JsonSubTypes.Type(value = OrderCancelled.class, name = "OrderCancelled"),
})
public sealed interface DomainEvent
        permits OrderCreated, InventoryReserved, InventoryReservationFailed, InventoryReleased,
                ReleaseInventory, PaymentCaptured, PaymentFailed, PaymentRefunded,
                OrderConfirmed, OrderCancelled {

    /**
     * Globally unique id for this event instance.
     *
     * <p>This is the deduplication key. It is generated once when the event is written to the
     * outbox and never regenerated, so a redelivery carries the <em>same</em> id — which is the
     * entire basis of the idempotent-consumer pattern.
     */
    UUID eventId();

    /**
     * The aggregate this event is about. Used as the Kafka partition key so that all events for one
     * order land on one partition and are therefore consumed in publication order. Without this,
     * {@code PaymentCaptured} could be processed before {@code OrderCreated}.
     */
    String aggregateId();

    Instant occurredAt();
}
