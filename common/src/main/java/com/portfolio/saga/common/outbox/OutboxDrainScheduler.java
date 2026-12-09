package com.portfolio.saga.common.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Timer that drives the outbox relay.
 *
 * <p><b>Why this is a separate bean.</b> Spring implements {@code @Transactional} with a proxy: the
 * annotation only takes effect when the call arrives from <em>outside</em> the bean. If the
 * {@code @Scheduled} method lived on {@link OutboxPublisher} and called {@code this.drainOnce()},
 * the call would bypass the proxy entirely and run with <b>no transaction</b> — and because the
 * annotation is still sitting there in the source, the code reads as though it works.
 *
 * <p>The timer can be switched off with {@code outbox.scheduler.enabled=false}. Tests that assert
 * on outbox <em>state</em> disable it and call {@link OutboxPublisher#drainOnce()} directly, so a
 * background thread cannot mutate rows mid-assertion; a dedicated test re-enables it to verify the
 * timer itself works.
 *
 * <p>That is not hypothetical here: the first version of this class had exactly that bug, and
 * {@code OutboxPublisherTest} caught it with {@code TransactionRequiredException: Query requires
 * transaction be in progress}. Splitting the trigger from the transactional worker makes the
 * mistake structurally impossible rather than merely avoided by discipline.
 */
@Component
@ConditionalOnProperty(name = "outbox.scheduler.enabled", havingValue = "true", matchIfMissing = true)
public class OutboxDrainScheduler {

    private static final Logger log = LoggerFactory.getLogger(OutboxDrainScheduler.class);

    private final OutboxPublisher publisher;

    public OutboxDrainScheduler(OutboxPublisher publisher) {
        this.publisher = publisher;
    }

    /**
     * {@code fixedDelay}, not {@code fixedRate}: the next run starts only after the previous one
     * finishes. With {@code fixedRate} a slow batch allows overlapping executions that contend for
     * the same rows and pile extra load on a broker that is already struggling.
     */
    @Scheduled(fixedDelayString = "${outbox.poll-interval-ms:200}")
    public void drain() {
        try {
            int published = publisher.drainOnce();
            if (published > 0) {
                log.debug("Published {} outbox entries", published);
            }
        } catch (Exception e) {
            // Spring's scheduler stops re-running a task that throws. Swallowing (with a log) keeps
            // the relay alive across transient database blips instead of silently dying forever.
            log.error("Outbox drain failed", e);
        }
    }

    @Scheduled(fixedDelayString = "${outbox.cleanup-interval-ms:3600000}")
    public void cleanup() {
        try {
            publisher.cleanupPublished();
        } catch (Exception e) {
            log.error("Outbox cleanup failed", e);
        }
    }
}
