package com.portfolio.saga.order.admin;

import com.portfolio.saga.common.outbox.OutboxEntry;
import com.portfolio.saga.common.outbox.OutboxRepository;
import com.portfolio.saga.common.outbox.OutboxStatus;
import java.util.List;
import java.util.Map;
import org.springframework.data.domain.Limit;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Operator tooling for the outbox.
 *
 * <p>A dead letter queue that nobody can inspect or replay is just a slower way of dropping
 * messages. This endpoint is the difference between "we park failures" and "we recover from
 * failures" — and being able to demonstrate the replay path is what makes the DLQ claim credible.
 */
@RestController
@RequestMapping("/admin/outbox")
public class OutboxAdminController {

    private final OutboxRepository outbox;

    public OutboxAdminController(OutboxRepository outbox) {
        this.outbox = outbox;
    }

    /** Queue depth by status. The number an on-call engineer looks at first. */
    @GetMapping("/stats")
    public Map<String, Long> stats() {
        return Map.of(
                "pending", outbox.countByStatus(OutboxStatus.PENDING),
                "published", outbox.countByStatus(OutboxStatus.PUBLISHED),
                "failed", outbox.countByStatus(OutboxStatus.FAILED));
    }

    /** Parked entries, with the error that parked them. */
    @GetMapping("/failed")
    public List<Map<String, Object>> failed(@RequestParam(defaultValue = "50") int limit) {
        return outbox.findByStatusOrderByCreatedAtAsc(OutboxStatus.FAILED, Limit.of(limit)).stream()
                .map(e -> Map.<String, Object>of(
                        "eventId", e.getEventId(),
                        "aggregateId", e.getAggregateId(),
                        "eventType", e.getEventType(),
                        "attempts", e.getAttempts(),
                        "lastError", e.getLastError() == null ? "" : e.getLastError(),
                        "createdAt", e.getCreatedAt()))
                .toList();
    }

    /**
     * Returns parked entries to PENDING so the poller retries them.
     *
     * <p>Safe to run more than once: consumers deduplicate on the event id, which is preserved
     * across the replay. This is why the id is generated at write time and never regenerated.
     */
    @PostMapping("/replay")
    @Transactional
    public ResponseEntity<Map<String, Object>> replayFailed(@RequestParam(defaultValue = "100") int limit) {
        List<OutboxEntry> failed = outbox.findByStatusOrderByCreatedAtAsc(OutboxStatus.FAILED, Limit.of(limit));
        failed.forEach(OutboxEntry::reset);
        return ResponseEntity.ok(Map.of(
                "replayed", failed.size(),
                "eventIds", failed.stream().map(OutboxEntry::getEventId).toList()));
    }
}
