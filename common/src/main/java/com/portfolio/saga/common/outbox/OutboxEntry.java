package com.portfolio.saga.common.outbox;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.UUID;

/**
 * A message awaiting publication, stored in the <em>same database</em> as the business data.
 *
 * <p>That co-location is the whole point. Writing an order row and publishing its event are two
 * separate systems, and there is no distributed transaction between Postgres and Kafka. Writing
 * both inside one local transaction to one database <em>is</em> atomic — so the outbox row and the
 * order row commit or roll back together, and a separate poller turns rows into Kafka messages
 * afterwards.
 */
@Entity
@Table(name = "outbox")
public class OutboxEntry {

    /** Doubles as the Kafka message id, so a redelivery is detectable downstream. */
    @Id
    @Column(name = "event_id", nullable = false, updatable = false)
    private UUID eventId;

    @Column(name = "aggregate_type", nullable = false, length = 64)
    private String aggregateType;

    /** Becomes the Kafka partition key, preserving per-aggregate ordering. */
    @Column(name = "aggregate_id", nullable = false, length = 128)
    private String aggregateId;

    @Column(name = "event_type", nullable = false, length = 128)
    private String eventType;

    @Column(name = "topic", nullable = false, length = 128)
    private String topic;

    @Column(name = "payload", nullable = false, columnDefinition = "text")
    private String payload;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 16)
    private OutboxStatus status = OutboxStatus.PENDING;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt = Instant.now();

    @Column(name = "published_at")
    private Instant publishedAt;

    @Column(name = "attempts", nullable = false)
    private int attempts;

    @Column(name = "last_error", length = 1024)
    private String lastError;

    /**
     * Optimistic lock. Belt-and-braces alongside {@code SELECT ... FOR UPDATE SKIP LOCKED}: the
     * pessimistic lock prevents two pollers grabbing the same row, and the version guards against
     * a lost update if the row is ever touched outside the poller's transaction.
     */
    @Version
    @Column(name = "version", nullable = false)
    private long version;

    protected OutboxEntry() {
        // Required by JPA. Deliberately protected, not public: application code must use the
        // factory below so an entry can never be constructed in an invalid state.
    }

    public static OutboxEntry of(UUID eventId, String aggregateType, String aggregateId,
                                 String eventType, String topic, String payload) {
        var entry = new OutboxEntry();
        entry.eventId = eventId;
        entry.aggregateType = aggregateType;
        entry.aggregateId = aggregateId;
        entry.eventType = eventType;
        entry.topic = topic;
        entry.payload = payload;
        entry.status = OutboxStatus.PENDING;
        entry.createdAt = Instant.now();
        return entry;
    }

    public void markPublished() {
        this.status = OutboxStatus.PUBLISHED;
        this.publishedAt = Instant.now();
        this.lastError = null;
    }

    /**
     * Records a failed publication attempt.
     *
     * @param maxAttempts after this many failures the entry is parked in {@link OutboxStatus#FAILED}
     *                    so one poison row cannot block the queue forever. Parked rows stay in the
     *                    table for an operator to inspect and replay — they are never dropped.
     */
    public void markFailed(String error, int maxAttempts) {
        this.attempts++;
        this.lastError = error == null ? null : error.substring(0, Math.min(error.length(), 1024));
        if (this.attempts >= maxAttempts) {
            this.status = OutboxStatus.FAILED;
        }
    }

    /** Returns a parked entry to the queue. Used by the operator replay endpoint. */
    public void reset() {
        this.status = OutboxStatus.PENDING;
        this.attempts = 0;
        this.lastError = null;
    }

    public UUID getEventId() {
        return eventId;
    }

    public String getAggregateType() {
        return aggregateType;
    }

    public String getAggregateId() {
        return aggregateId;
    }

    public String getEventType() {
        return eventType;
    }

    public String getTopic() {
        return topic;
    }

    public String getPayload() {
        return payload;
    }

    public OutboxStatus getStatus() {
        return status;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getPublishedAt() {
        return publishedAt;
    }

    public int getAttempts() {
        return attempts;
    }

    public String getLastError() {
        return lastError;
    }
}
