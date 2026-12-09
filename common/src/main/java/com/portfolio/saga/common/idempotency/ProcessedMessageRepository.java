package com.portfolio.saga.common.idempotency;

import java.time.Instant;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface ProcessedMessageRepository extends JpaRepository<ProcessedMessage, ProcessedMessage.Key> {

    /**
     * Atomically claims an event for processing.
     *
     * <p>A native {@code INSERT ... ON CONFLICT DO NOTHING} rather than {@code repository.save()},
     * for two reasons — both discovered by {@code IdempotentProcessorTest}:
     *
     * <ol>
     *   <li><b>{@code save()} does not insert here.</b> {@link ProcessedMessage} has an assigned
     *       (non-generated) composite id, so Spring Data's {@code isNew()} check sees a non-null id
     *       and routes to {@code EntityManager.merge()}. Merge issues a SELECT and then an UPDATE —
     *       it never violates the primary key, so <em>every duplicate was silently accepted</em> and
     *       the dedup did nothing at all. The annotation-level code looked perfectly correct.
     *   <li><b>Exceptions are the wrong control flow inside a transaction.</b> Catching a
     *       {@code DataIntegrityViolationException} still leaves the surrounding transaction marked
     *       rollback-only in many configurations, so suppressing a duplicate would abort the
     *       consumer's whole transaction. Returning an affected-row count keeps the transaction
     *       healthy and expresses the intent directly.
     * </ol>
     *
     * @return 1 if this call claimed the event, 0 if it was already claimed
     */
    @Modifying
    @Query(value = """
                   INSERT INTO processed_message (consumer_group, event_id, processed_at)
                   VALUES (:consumerGroup, :eventId, :processedAt)
                   ON CONFLICT (consumer_group, event_id) DO NOTHING
                   """, nativeQuery = true)
    int claim(@Param("consumerGroup") String consumerGroup,
              @Param("eventId") java.util.UUID eventId,
              @Param("processedAt") Instant processedAt);

    /**
     * Bounded retention. The dedup table would otherwise grow forever. The window must comfortably
     * exceed the broker's retention plus any realistic replay horizon, or a legitimate replay would
     * be treated as new work.
     */
    @Modifying
    @Query("delete from ProcessedMessage p where p.processedAt < :cutoff")
    int deleteProcessedBefore(@Param("cutoff") Instant cutoff);
}
