package com.portfolio.saga.common.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.portfolio.saga.common.events.DomainEvent;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * The only supported way to emit a domain event.
 *
 * <p>Services never call {@code KafkaTemplate.send()} directly. They call this, inside the same
 * transaction as their business write, and the poller does the rest.
 *
 * <p>{@link Propagation#MANDATORY} enforces that at runtime: if a caller invokes this outside an
 * active transaction, it throws immediately rather than writing an outbox row that could commit
 * independently of the business data. The pattern's guarantee is only real if the two writes share
 * a transaction, so the code refuses to be used incorrectly instead of silently degrading.
 */
@Component
public class OutboxWriter {

    private final OutboxRepository repository;
    private final ObjectMapper objectMapper;

    public OutboxWriter(OutboxRepository repository, ObjectMapper objectMapper) {
        this.repository = repository;
        this.objectMapper = objectMapper;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public OutboxEntry write(String aggregateType, String topic, DomainEvent event) {
        String payload;
        try {
            payload = objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            // Serialisation failure must abort the business transaction. Committing an order whose
            // event can never be published would silently strand the saga forever.
            throw new IllegalStateException("Unable to serialise event " + event.getClass().getSimpleName(), e);
        }

        var entry = OutboxEntry.of(
                event.eventId(),
                aggregateType,
                event.aggregateId(),
                event.getClass().getSimpleName(),
                topic,
                payload);

        return repository.save(entry);
    }
}
