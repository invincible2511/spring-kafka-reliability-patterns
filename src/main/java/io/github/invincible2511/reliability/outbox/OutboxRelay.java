package io.github.invincible2511.reliability.outbox;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Polling publisher for the transactional outbox.
 *
 * <p>Each batch runs in one database transaction: lock unpublished rows, send them, wait for every Kafka
 * acknowledgement, mark them published, commit. A failure anywhere rolls the transaction back and the rows are
 * picked up again on the next poll. A crash after Kafka acknowledged but before the commit re-publishes the batch,
 * so delivery is at-least-once and consumers must be idempotent.
 */
@Component
@ConditionalOnProperty(prefix = "outbox.relay", name = "enabled", havingValue = "true", matchIfMissing = true)
public class OutboxRelay {

    public static final String EVENT_ID_HEADER = "eventId";
    public static final String EVENT_TYPE_HEADER = "eventType";

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final OutboxRepository repository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final TransactionTemplate transactionTemplate;
    private final OutboxRelayProperties properties;
    private final Counter published;

    public OutboxRelay(
            OutboxRepository repository,
            KafkaTemplate<String, String> kafkaTemplate,
            PlatformTransactionManager transactionManager,
            OutboxRelayProperties properties,
            MeterRegistry meterRegistry) {
        this.repository = repository;
        this.kafkaTemplate = kafkaTemplate;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.properties = properties;
        this.published = Counter.builder("outbox.events.published")
                .description("Outbox rows acknowledged by Kafka and marked published")
                .register(meterRegistry);
    }

    @Scheduled(fixedDelayString = "${outbox.relay.poll-interval:500ms}")
    public void relayPending() {
        try {
            int count;
            do {
                count = relayBatch();
            } while (count == properties.batchSize());
        } catch (RuntimeException e) {
            log.warn("Outbox relay batch failed; rows stay unpublished and will be retried", e);
        }
    }

    /** Publishes at most one batch and returns how many rows it marked published. */
    public int relayBatch() {
        Integer count = transactionTemplate.execute(status -> {
            List<OutboxEvent> batch = repository.lockNextBatch(properties.batchSize());
            if (batch.isEmpty()) {
                return 0;
            }
            awaitAcknowledgements(batch.stream().map(this::send).toList());
            repository.markPublished(batch.stream().map(OutboxEvent::id).toList());
            return batch.size();
        });
        int relayed = count == null ? 0 : count;
        if (relayed > 0) {
            published.increment(relayed);
            log.debug("Published {} outbox events", relayed);
        }
        return relayed;
    }

    private CompletableFuture<?> send(OutboxEvent event) {
        ProducerRecord<String, String> record =
                new ProducerRecord<>(event.topic(), event.messageKey(), event.payload());
        record.headers().add(EVENT_ID_HEADER, event.eventId().toString().getBytes(UTF_8));
        record.headers().add(EVENT_TYPE_HEADER, event.eventType().getBytes(UTF_8));
        return kafkaTemplate.send(record);
    }

    private void awaitAcknowledgements(List<CompletableFuture<?>> acks) {
        try {
            CompletableFuture.allOf(acks.toArray(CompletableFuture[]::new))
                    .get(properties.sendTimeout().toMillis(), MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new OutboxRelayException("Interrupted while waiting for Kafka acknowledgements", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new OutboxRelayException("Kafka did not acknowledge the outbox batch", e);
        }
    }
}
