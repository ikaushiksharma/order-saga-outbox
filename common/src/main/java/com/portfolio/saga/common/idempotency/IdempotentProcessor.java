package com.portfolio.saga.common.idempotency;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Turns at-least-once delivery into effectively-once processing.
 *
 * <p>The critical detail is that the dedup marker and the business side effect commit in the
 * <b>same transaction</b>. The naive version —
 *
 * <pre>{@code
 * if (repository.existsById(key)) return;   // check
 * handler.run();                            // act
 * repository.save(new ProcessedMessage(..)); // mark
 * }</pre>
 *
 * — has two independent bugs:
 * <ol>
 *   <li><b>Check-then-act race:</b> two consumer threads (or two pods after a rebalance) can both
 *       pass the {@code exists} check before either writes the marker, and both perform the side
 *       effect.
 *   <li><b>Crash window:</b> if the process dies between {@code handler.run()} and {@code save},
 *       the side effect happened but was never marked, so redelivery repeats it.
 * </ol>
 *
 * <p>Both disappear when the marker and the side effect share one transaction: either both commit
 * or neither does. The race is then resolved by the database's primary key constraint rather than
 * by application logic — the row count from {@code INSERT ... ON CONFLICT DO NOTHING} <em>is</em>
 * the duplicate detection. Letting the database arbitrate uniqueness is both correct under
 * concurrency and cheaper than any application-level lock.
 *
 * <p>Note this makes the marker write the <em>first</em> statement, so the constraint fires before
 * any expensive work is done.
 */
@Component
public class IdempotentProcessor {

    private static final Logger log = LoggerFactory.getLogger(IdempotentProcessor.class);

    private final ProcessedMessageRepository repository;
    private final Counter processedCounter;
    private final Counter duplicateCounter;

    public IdempotentProcessor(ProcessedMessageRepository repository, MeterRegistry meterRegistry) {
        this.repository = repository;
        this.processedCounter = Counter.builder("consumer.processed").register(meterRegistry);
        this.duplicateCounter = Counter.builder("consumer.duplicates.suppressed").register(meterRegistry);
    }

    /**
     * Runs {@code action} exactly once per (consumerGroup, eventId).
     *
     * @return true if the action ran, false if it was suppressed as a duplicate
     */
    @Transactional(propagation = Propagation.REQUIRED)
    public boolean processOnce(String consumerGroup, UUID eventId, Runnable action) {
        return processOnce(consumerGroup, eventId, () -> {
            action.run();
            return true;
        });
    }

    @Transactional(propagation = Propagation.REQUIRED)
    public <T> boolean processOnce(String consumerGroup, UUID eventId, Supplier<T> action) {
        // The claim is the FIRST statement, so the duplicate is detected before any expensive work
        // is done. It runs as a real INSERT ... ON CONFLICT DO NOTHING, so the database -- not
        // application logic -- arbitrates the race between concurrent deliveries.
        int claimed = repository.claim(consumerGroup, eventId, Instant.now());
        if (claimed == 0) {
            duplicateCounter.increment();
            log.debug("Suppressed duplicate delivery of {} for group {}", eventId, consumerGroup);
            return false;
        }

        action.get();
        processedCounter.increment();
        return true;
    }

    @Scheduled(fixedDelayString = "${idempotency.cleanup-interval-ms:86400000}")
    @Transactional
    public void cleanup() {
        int deleted = repository.deleteProcessedBefore(Instant.now().minus(Duration.ofDays(30)));
        if (deleted > 0) {
            log.info("Cleaned up {} processed-message markers", deleted);
        }
    }
}
