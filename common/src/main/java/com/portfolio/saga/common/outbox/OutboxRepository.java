package com.portfolio.saga.common.outbox;

import jakarta.persistence.LockModeType;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.data.domain.Limit;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.jpa.repository.QueryHints;
import org.springframework.data.repository.query.Param;

public interface OutboxRepository extends JpaRepository<OutboxEntry, UUID> {

    /**
     * Claims a batch of pending entries for this poller instance.
     *
     * <p>{@code PESSIMISTIC_WRITE} + {@code jakarta.persistence.lock.timeout = -2} makes Hibernate
     * emit {@code SELECT ... FOR UPDATE SKIP LOCKED}.
     *
     * <p>{@code SKIP LOCKED} is what makes the poller horizontally scalable. Without it, a second
     * instance running the same query <em>blocks</em> on the rows the first has locked, so adding
     * pollers adds no throughput at all — they just queue behind each other. With it, the second
     * instance steps over locked rows and immediately picks up different work. This one clause is
     * the difference between a competing-consumers queue and a serialised one.
     *
     * <p>Ordering by {@code created_at} preserves publication order per aggregate, which the
     * partition key then preserves through Kafka.
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @QueryHints(@jakarta.persistence.QueryHint(name = "jakarta.persistence.lock.timeout", value = "-2"))
    @Query("""
           select o from OutboxEntry o
           where o.status = com.portfolio.saga.common.outbox.OutboxStatus.PENDING
           order by o.createdAt asc
           """)
    List<OutboxEntry> claimPending(Limit limit);

    List<OutboxEntry> findByStatusOrderByCreatedAtAsc(OutboxStatus status, Limit limit);

    long countByStatus(OutboxStatus status);

    /**
     * Housekeeping. Published rows are useless once consumed, and an unbounded outbox table
     * eventually makes the poller's index scan slower than the work it is doing.
     */
    @Modifying
    @Query("delete from OutboxEntry o where o.status = com.portfolio.saga.common.outbox.OutboxStatus.PUBLISHED and o.publishedAt < :cutoff")
    int deletePublishedBefore(@Param("cutoff") Instant cutoff);
}
