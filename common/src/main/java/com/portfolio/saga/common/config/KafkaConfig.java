package com.portfolio.saga.common.config;

import com.portfolio.saga.common.events.Topics;
import java.time.Duration;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

/**
 * Kafka wiring shared by all three services.
 *
 * <p>Every setting here is a durability or correctness decision, not a default.
 */
@Configuration
public class KafkaConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaConfig.class);

    @Bean
    public ProducerFactory<String, String> producerFactory(KafkaProperties properties) {
        var config = properties.buildProducerProperties(null);

        // acks=all: the leader waits for every in-sync replica before acknowledging. With acks=1 a
        // leader crash immediately after acking loses the message -- and the outbox row would
        // already have been marked PUBLISHED, so it would be lost permanently.
        config.put(ProducerConfig.ACKS_CONFIG, "all");

        // Idempotent producer: the broker deduplicates by (producer id, sequence number), so an
        // internal retry after a network timeout cannot append the record twice.
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        // Safe to set high because idempotence prevents duplicates from retries.
        config.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);

        // With idempotence enabled, 5 is the maximum Kafka still guarantees ordering for.
        config.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);

        // Small batching window: trades a few ms of latency for markedly better throughput.
        config.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        config.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30_000);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 10_000);

        return new DefaultKafkaProducerFactory<>(config);
    }

    @Bean
    public KafkaTemplate<String, String> kafkaTemplate(ProducerFactory<String, String> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    /**
     * Consumer error handling: retry with exponential backoff, then route to a dead letter topic.
     *
     * <p>Why a DLT and not infinite retry: a genuinely un-processable record (a schema the consumer
     * cannot parse, a business invariant it can never satisfy) would otherwise be retried forever,
     * and because Kafka partitions are strictly ordered, <em>every subsequent record on that
     * partition is blocked behind it</em>. That is head-of-line blocking, and it turns one bad
     * message into a full partition outage. Parking the record in a DLT keeps the partition moving
     * while preserving the message for inspection and replay.
     */
    @Bean
    public DefaultErrorHandler kafkaErrorHandler(
            KafkaTemplate<String, String> kafkaTemplate,
            @Value("${kafka.retry.initial-interval-ms:500}") long initialInterval,
            @Value("${kafka.retry.multiplier:2.0}") double multiplier,
            @Value("${kafka.retry.max-interval-ms:10000}") long maxInterval,
            @Value("${kafka.retry.max-elapsed-ms:60000}") long maxElapsed) {

        var recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate,
                (record, exception) -> {
                    log.error("Routing record from {}-{} offset {} to DLT after exhausting retries",
                            record.topic(), record.partition(), record.offset(), exception);
                    // Same partition number on the DLT preserves per-key ordering of failures,
                    // which matters when replaying a batch back in order.
                    return new TopicPartition(record.topic() + Topics.DLT_SUFFIX, record.partition());
                });

        var backOff = new ExponentialBackOff(initialInterval, multiplier);
        backOff.setMaxInterval(maxInterval);
        // Bounded total retry time: an unbounded budget is indistinguishable from infinite retry
        // and reintroduces the head-of-line blocking the DLT is meant to prevent.
        backOff.setMaxElapsedTime(maxElapsed);

        var handler = new DefaultErrorHandler(recoverer, backOff);

        // Deserialisation and null-payload problems can never succeed on retry. Retrying them just
        // burns the backoff budget before the record reaches the DLT it was always destined for.
        handler.addNotRetryableExceptions(
                org.springframework.kafka.support.serializer.DeserializationException.class,
                com.fasterxml.jackson.core.JsonProcessingException.class,
                IllegalArgumentException.class);

        return handler;
    }

    @Bean
    public Duration defaultPollTimeout() {
        return Duration.ofSeconds(1);
    }
}
