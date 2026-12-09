package com.portfolio.saga.common.outbox;

public enum OutboxStatus {
    /** Committed with the business transaction, not yet on the broker. */
    PENDING,
    /** Successfully handed to Kafka and acknowledged by all in-sync replicas. */
    PUBLISHED,
    /** Exceeded the retry budget. Parked for operator inspection — never silently dropped. */
    FAILED
}
