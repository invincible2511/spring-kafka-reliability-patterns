package io.github.invincible2511.reliability.outbox;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.RecordTooLargeException;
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
 * <p>Each batch runs in one database transaction: lock waiting rows, send them, wait for the acknowledgements, mark
 * the acknowledged rows published, commit. A row Kafka refuses for good is set aside with the reason. Any other row
 * that fails is tried again later; if nothing got through to its topic, the topic is paused for
 * {@code outbox.relay.retry-delay} so that its events do not hold up other topics. A crash after Kafka acknowledged but before the commit re-publishes
 * the batch, so delivery is at-least-once and consumers must be idempotent.
 */
@Component
@ConditionalOnProperty(prefix = "outbox.relay", name = "enabled", havingValue = "true", matchIfMissing = true)
public class OutboxRelay {

    public static final String EVENT_ID_HEADER = "eventId";
    public static final String EVENT_TYPE_HEADER = "eventType";

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    /**
     * Failures that only a change to the event or the configuration can fix. Keep this list short: an event set aside
     * by mistake is not published, while any other failure is simply tried again. SerializationException is left out
     * because some serializers also throw it when their schema registry is down.
     */
    private static final Set<Class<? extends Throwable>> REJECTED =
            Set.of(RecordTooLargeException.class, InvalidTopicException.class);

    /** Thrown by a send that waited max.block.ms for a topic it could not reach. */
    private static final Set<Class<? extends Throwable>> BLOCKED =
            Set.of(org.apache.kafka.common.errors.TimeoutException.class);

    private final OutboxRepository repository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final TransactionTemplate transactionTemplate;
    private final OutboxRelayProperties properties;
    private final Counter published;
    private final Map<String, Long> pausedUntil = new ConcurrentHashMap<>();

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
            log.warn("Outbox relay batch did not complete; unsent rows will be retried", e);
        }
    }

    /**
     * Relays at most one batch and returns how many rows it marked published.
     *
     * @throws OutboxRelayException if some events could not be sent. Progress on the others is already committed.
     */
    public int relayBatch() {
        BatchResult result = transactionTemplate.execute(status -> {
            List<OutboxEvent> batch = repository.lockNextBatch(properties.batchSize(), pausedTopics());
            BatchResult sent = publish(batch);
            if (!sent.published().isEmpty()) {
                repository.markPublished(sent.published());
            }
            sent.rejected().forEach(repository::markRejected);
            return sent;
        });
        int relayed = result.published().size();
        if (relayed > 0) {
            published.increment(relayed);
            log.debug("Published {} outbox events", relayed);
        }
        result.rejected().forEach((id, reason) -> log.error("Kafka refused outbox row {}, set aside: {}", id, reason));
        if (result.failure() != null) {
            throw new OutboxRelayException("Some outbox events were not sent", result.failure());
        }
        return relayed;
    }

    private BatchResult publish(List<OutboxEvent> batch) {
        long deadline = System.nanoTime() + properties.sendTimeout().toNanos();
        Map<OutboxEvent, CompletableFuture<?>> acks = new LinkedHashMap<>();
        Set<String> unreachable = new HashSet<>();
        Throwable failure = null;
        for (OutboxEvent event : batch) {
            if (System.nanoTime() >= deadline) {
                failure = new TimeoutException("send-timeout reached before the whole batch was sent");
                break;
            }
            // Each send to an unreachable topic blocks for max.block.ms, so one attempt per batch is enough.
            if (unreachable.contains(event.topic())) {
                continue;
            }
            CompletableFuture<?> ack = send(event);
            acks.put(event, ack);
            if (ack.isCompletedExceptionally() && cause(ack.exceptionNow(), BLOCKED) != null) {
                unreachable.add(event.topic());
            }
        }

        List<Long> publishedIds = new ArrayList<>();
        Map<Long, String> rejected = new LinkedHashMap<>();
        Set<String> failedTopics = new HashSet<>();
        Set<String> workingTopics = new HashSet<>();
        for (Map.Entry<OutboxEvent, CompletableFuture<?>> entry : acks.entrySet()) {
            OutboxEvent event = entry.getKey();
            try {
                entry.getValue().get(Math.max(0, deadline - System.nanoTime()), NANOSECONDS);
                publishedIds.add(event.id());
                workingTopics.add(event.topic());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new OutboxRelayException("Interrupted while waiting for Kafka acknowledgements", e);
            } catch (TimeoutException e) {
                failure = e;
                failedTopics.add(event.topic());
            } catch (ExecutionException e) {
                Throwable rejection = cause(e.getCause(), REJECTED);
                if (rejection == null) {
                    failure = e.getCause();
                    failedTopics.add(event.topic());
                } else {
                    rejected.put(event.id(), rejection.getClass().getSimpleName() + ": " + rejection.getMessage());
                }
            }
        }
        failedTopics.removeAll(workingTopics);
        failedTopics.forEach(topic -> pausedUntil.put(topic, System.nanoTime() + properties.retryDelay().toNanos()));
        return new BatchResult(publishedIds, rejected, failure);
    }

    private CompletableFuture<?> send(OutboxEvent event) {
        ProducerRecord<String, String> record =
                new ProducerRecord<>(event.topic(), event.messageKey(), event.payload());
        record.headers().add(EVENT_ID_HEADER, event.eventId().toString().getBytes(UTF_8));
        record.headers().add(EVENT_TYPE_HEADER, event.eventType().getBytes(UTF_8));
        if (event.traceParent() != null) {
            record.headers().add(OutboxWriter.TRACE_PARENT, event.traceParent().getBytes(UTF_8));
        }
        try {
            return kafkaTemplate.send(record);
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    /** Topics that failed a moment ago. Without this, a batch full of their events would hide every other topic. */
    private String[] pausedTopics() {
        long now = System.nanoTime();
        pausedUntil.values().removeIf(until -> until - now <= 0);
        return pausedUntil.keySet().toArray(String[]::new);
    }

    private static Throwable cause(Throwable failure, Set<Class<? extends Throwable>> types) {
        for (Throwable t = failure; t != null; t = t.getCause()) {
            if (types.contains(t.getClass())) {
                return t;
            }
        }
        return null;
    }

    private record BatchResult(List<Long> published, Map<Long, String> rejected, Throwable failure) {
    }
}
