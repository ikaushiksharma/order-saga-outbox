package com.portfolio.saga.common.outbox;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.Limit;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Drains the outbox to Kafka.
 *
 * <p>This is the "relay" half of the transactional outbox pattern. It is intentionally simple and
 * intentionally <em>at-least-once</em>: an entry can be published to Kafka and then fail to be
 * marked {@code PUBLISHED} (say the pod dies in between), in which case it is republished later.
 *
 * <p>That is not a bug to be engineered away — it is the honest guarantee of the pattern, and it is
 * why every consumer is idempotent. Chasing exactly-once here would require a distributed
 * transaction between Postgres and Kafka, which is exactly the thing the outbox exists to avoid.
 * The event id is stable across redeliveries, so duplicates are cheap to detect downstream.
 *
 * <p>Polling rather than change-data-capture (Debezium) is a deliberate simplicity trade-off; see
 * ARCHITECTURE.md for when CDC becomes the better call.
 */
@Component
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final OutboxRepository repository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final int batchSize;
    private final int maxAttempts;
    private final Duration sendTimeout;
    private final Counter publishedCounter;
    private final Counter failedCounter;

    public OutboxPublisher(
            OutboxRepository repository,
            KafkaTemplate<String, String> kafkaTemplate,
            MeterRegistry meterRegistry,
            @Value("${outbox.batch-size:100}") int batchSize,
            @Value("${outbox.max-attempts:5}") int maxAttempts,
            @Value("${outbox.send-timeout-ms:5000}") long sendTimeoutMs) {
        this.repository = repository;
        this.kafkaTemplate = kafkaTemplate;
        this.batchSize = batchSize;
        this.maxAttempts = maxAttempts;
        this.sendTimeout = Duration.ofMillis(sendTimeoutMs);
        this.publishedCounter = Counter.builder("outbox.published").register(meterRegistry);
        this.failedCounter = Counter.builder("outbox.failed").register(meterRegistry);
    }

    /**
     * Publishes one batch.
     *
     * <p><b>Must be invoked through the Spring proxy</b> — i.e. from a different bean
     * ({@link OutboxDrainScheduler}), never from another method of this class. Spring implements
     * {@code @Transactional} with a proxy, so a self-invocation ({@code this.drainOnce()}) calls
     * the raw method directly and <em>silently runs with no transaction at all</em>. That is why
     * the scheduling trigger lives in a separate bean rather than being a {@code @Scheduled} method
     * here. The failure mode is quiet: the annotation looks correct and simply does nothing.
     *
     * <p>{@code REQUIRES_NEW} gives each batch its own short transaction. Rows are locked with
     * {@code SKIP LOCKED} for the duration, so the transaction must be short — holding locks across
     * a slow Kafka send would stall every other poller instance.
     *
     * @return number of entries successfully published
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public int drainOnce() {
        List<OutboxEntry> batch = repository.claimPending(Limit.of(batchSize));
        if (batch.isEmpty()) {
            return 0;
        }

        int published = 0;
        for (OutboxEntry entry : batch) {
            try {
                send(entry);
                entry.markPublished();
                publishedCounter.increment();
                published++;
            } catch (InterruptedException e) {
                // Shutting down. Everything not yet sent stays PENDING.
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                failedCounter.increment();
                if (isBrokerProblem(e)) {
                    // Kafka is down or slow, so nothing is wrong with this entry. Counting it as an
                    // attempt would park every waiting event after a short outage, and trying the
                    // rest of the batch would only wait for the same timeout again.
                    log.warn("Kafka is not accepting events, will retry outbox entry {}: {}",
                            entry.getEventId(), e.getMessage());
                    break;
                }
                // One bad entry must not abort the batch -- otherwise a single poison message
                // blocks every well-formed event behind it (head-of-line blocking).
                entry.markFailed(e.getMessage(), maxAttempts);
                log.warn("Failed to publish outbox entry {} (attempt {}): {}",
                        entry.getEventId(), entry.getAttempts(), e.getMessage());
            }
        }
        return published;
    }

    /** True when the same record could be accepted later: no answer, no leader, lost connection. */
    private static boolean isBrokerProblem(Throwable error) {
        for (Throwable e = error; e != null; e = e.getCause()) {
            if (e instanceof RetriableException || e instanceof TimeoutException) {
                return true;
            }
        }
        return false;
    }

    private void send(OutboxEntry entry) throws Exception {
        var record = new ProducerRecord<>(
                entry.getTopic(),
                null,                       // let the partitioner hash the key
                entry.getAggregateId(),     // key: guarantees per-aggregate ordering
                entry.getPayload());

        // Headers travel with the message so consumers can deduplicate and trace without parsing
        // the body first.
        record.headers().add(new RecordHeader("event-id",
                entry.getEventId().toString().getBytes(java.nio.charset.StandardCharsets.UTF_8)));
        record.headers().add(new RecordHeader("event-type",
                entry.getEventType().getBytes(java.nio.charset.StandardCharsets.UTF_8)));

        // Blocking get with a timeout: we must know the broker accepted the record BEFORE marking
        // the row published. Firing async and marking optimistically would lose events on a broker
        // failure -- precisely the failure mode the outbox exists to prevent.
        kafkaTemplate.send(record).get(sendTimeout.toMillis(), TimeUnit.MILLISECONDS);
    }

    /**
     * Deletes long-published rows. Without it the table grows without bound and the poller's index
     * scan degrades. Triggered by {@link OutboxDrainScheduler}, never self-invoked.
     */
    @Transactional
    public int cleanupPublished() {
        int deleted = repository.deletePublishedBefore(Instant.now().minus(Duration.ofDays(7)));
        if (deleted > 0) {
            log.info("Cleaned up {} published outbox entries", deleted);
        }
        return deleted;
    }
}
