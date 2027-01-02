package com.portfolio.saga.order.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.portfolio.saga.common.outbox.OutboxEntry;
import com.portfolio.saga.common.outbox.OutboxPublisher;
import com.portfolio.saga.common.outbox.OutboxRepository;
import com.portfolio.saga.common.outbox.OutboxStatus;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.DisconnectException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

/** What the relay does when Kafka says no. Needs no containers: the failures are the input. */
class OutboxPublisherFailureTest {

    private static final int MAX_ATTEMPTS = 5;

    private final OutboxRepository repository = mock();
    private final KafkaTemplate<String, String> kafka = mock();
    private final OutboxPublisher publisher = new OutboxPublisher(
            repository, kafka, new SimpleMeterRegistry(), 100, MAX_ATTEMPTS, 50);

    private final OutboxEntry first = entry();
    private final OutboxEntry second = entry();

    private static OutboxEntry entry() {
        return OutboxEntry.of(UUID.randomUUID(), "Order", "o1", "OrderCreated", "orders", "{}");
    }

    private void kafkaAnswers(CompletableFuture<?> answer) {
        when(repository.claimPending(any())).thenReturn(List.of(first, second));
        when(kafka.send(any(ProducerRecord.class))).thenAnswer(call -> answer);
    }

    @Test
    @DisplayName("an outage longer than the retry budget parks nothing, and one wait ends the batch")
    void outageKeepsEntriesPending() {
        kafkaAnswers(CompletableFuture.failedFuture(new DisconnectException("broker is down")));

        for (int i = 0; i < MAX_ATTEMPTS + 1; i++) {
            assertThat(publisher.drainOnce()).isZero();
        }

        assertThat(List.of(first, second)).allSatisfy(e -> {
            assertThat(e.getStatus()).isEqualTo(OutboxStatus.PENDING);
            assertThat(e.getAttempts()).isZero();
        });
        verify(kafka, times(MAX_ATTEMPTS + 1)).send(any(ProducerRecord.class));
    }

    @Test
    @DisplayName("no answer within the send timeout counts as an outage too")
    void silentBrokerKeepsEntriesPending() {
        kafkaAnswers(new CompletableFuture<>());

        publisher.drainOnce();

        assertThat(first.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(first.getAttempts()).isZero();
    }

    @Test
    @DisplayName("a message Kafka will never accept is parked, and does not hold up the next one")
    void badMessageIsParked() {
        kafkaAnswers(CompletableFuture.failedFuture(new RecordTooLargeException("too large")));

        for (int i = 0; i < MAX_ATTEMPTS; i++) {
            publisher.drainOnce();
        }

        assertThat(first.getStatus()).isEqualTo(OutboxStatus.FAILED);
        assertThat(second.getAttempts()).isEqualTo(MAX_ATTEMPTS);
    }
}
