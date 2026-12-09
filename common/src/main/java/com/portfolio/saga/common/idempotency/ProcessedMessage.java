package com.portfolio.saga.common.idempotency;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EmbeddedId;
import jakarta.persistence.Embeddable;
import jakarta.persistence.Table;
import java.io.Serializable;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * A record that this consumer group has already handled a given event.
 *
 * <p>The primary key is the composite {@code (consumerGroup, eventId)} — not {@code eventId} alone.
 * Different services legitimately consume the <em>same</em> event and each must process it once;
 * keying on the event id alone would mean whichever service consumed first would suppress the
 * others entirely.
 */
@Entity
@Table(name = "processed_message")
public class ProcessedMessage {

    @EmbeddedId
    private Key id;

    @Column(name = "processed_at", nullable = false)
    private Instant processedAt = Instant.now();

    protected ProcessedMessage() {
    }

    public ProcessedMessage(String consumerGroup, UUID eventId) {
        this.id = new Key(consumerGroup, eventId);
        this.processedAt = Instant.now();
    }

    public Key getId() {
        return id;
    }

    public Instant getProcessedAt() {
        return processedAt;
    }

    @Embeddable
    public static class Key implements Serializable {

        @Column(name = "consumer_group", nullable = false, length = 128)
        private String consumerGroup;

        @Column(name = "event_id", nullable = false)
        private UUID eventId;

        protected Key() {
        }

        public Key(String consumerGroup, UUID eventId) {
            this.consumerGroup = consumerGroup;
            this.eventId = eventId;
        }

        public String getConsumerGroup() {
            return consumerGroup;
        }

        public UUID getEventId() {
            return eventId;
        }

        // equals/hashCode are mandatory for a JPA composite key: Hibernate uses them for identity
        // in the persistence context. Omitting them causes duplicate-insert and cache-miss bugs
        // that only surface under specific flush orderings.
        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Key key)) {
                return false;
            }
            return Objects.equals(consumerGroup, key.consumerGroup) && Objects.equals(eventId, key.eventId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(consumerGroup, eventId);
        }
    }
}
