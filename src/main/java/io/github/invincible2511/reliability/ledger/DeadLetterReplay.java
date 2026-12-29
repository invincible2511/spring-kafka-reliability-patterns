package io.github.invincible2511.reliability.ledger;

import io.github.invincible2511.reliability.events.Topics;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Sends dead-lettered records to the main topic again, after someone fixed the cause.
 *
 * <p>Progress is kept as the offsets of a separate consumer group, committed only after Kafka acknowledged the copies.
 * A crash in between sends some records twice, which the idempotent consumer absorbs. So do two calls at the same time
 * on different instances, but a record that still fails then returns to the dead-letter topic twice.
 */
@Component
class DeadLetterReplay {

    static final String DEAD_LETTER_TOPIC = Topics.PAYMENT_EVENTS + "-dlt";
    static final String GROUP_ID = PaymentEventListener.GROUP_ID + "-dlt-replay";

    private static final Logger log = LoggerFactory.getLogger(DeadLetterReplay.class);
    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    private final ConsumerFactory<String, String> consumerFactory;
    private final KafkaTemplate<String, String> kafkaTemplate;

    DeadLetterReplay(ConsumerFactory<String, String> consumerFactory, KafkaTemplate<String, String> kafkaTemplate) {
        this.consumerFactory = consumerFactory;
        this.kafkaTemplate = kafkaTemplate;
    }

    /** Replays at most {@code limit} records that no earlier call has replayed, and returns how many it sent. */
    synchronized int replay(int limit) {
        int replayed = 0;
        try (Consumer<String, String> consumer = consumerFactory.createConsumer(GROUP_ID, null)) {
            List<TopicPartition> partitions = consumer.partitionsFor(DEAD_LETTER_TOPIC).stream()
                    .map(p -> new TopicPartition(p.topic(), p.partition()))
                    .toList();
            consumer.assign(partitions);
            // A record that fails again lands behind these offsets, so one call cannot loop over it.
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
            long deadline = System.nanoTime() + TIMEOUT.toNanos();
            while (replayed < limit && partitions.stream().anyMatch(p -> consumer.position(p) < end.get(p))) {
                if (System.nanoTime() >= deadline) {
                    throw new IllegalStateException("Replay timed out after " + replayed + " records; call it again");
                }
                List<ConsumerRecord<String, String>> chunk = new ArrayList<>();
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    boolean inRange = record.offset() < end.get(new TopicPartition(record.topic(), record.partition()));
                    if (inRange && replayed + chunk.size() < limit) {
                        chunk.add(record);
                    }
                }
                sendAndCommit(chunk, consumer);
                replayed += chunk.size();
            }
        }
        log.info("Replayed {} dead-lettered records", replayed);
        return replayed;
    }

    /** Counts the records no call has replayed yet. */
    long countWaiting() {
        try (Consumer<String, String> consumer = consumerFactory.createConsumer(GROUP_ID, "-count")) {
            List<TopicPartition> partitions = consumer.partitionsFor(DEAD_LETTER_TOPIC).stream()
                    .map(p -> new TopicPartition(p.topic(), p.partition()))
                    .toList();
            Map<TopicPartition, Long> first = consumer.beginningOffsets(partitions);
            Map<TopicPartition, OffsetAndMetadata> replayed = consumer.committed(Set.copyOf(partitions));
            return consumer.endOffsets(partitions).entrySet().stream()
                    .mapToLong(end -> {
                        OffsetAndMetadata next = replayed.get(end.getKey());
                        long from = next == null ? 0 : next.offset();
                        return end.getValue() - Math.max(from, first.get(end.getKey()));
                    })
                    .sum();
        }
    }

    private void sendAndCommit(List<ConsumerRecord<String, String>> chunk, Consumer<String, String> consumer) {
        if (chunk.isEmpty()) {
            return;
        }
        CompletableFuture<?>[] acks = chunk.stream().map(this::send).toArray(CompletableFuture[]::new);
        CompletableFuture.allOf(acks).orTimeout(TIMEOUT.toSeconds(), TimeUnit.SECONDS).join();
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        chunk.forEach(r -> offsets.put(
                new TopicPartition(r.topic(), r.partition()), new OffsetAndMetadata(r.offset() + 1)));
        consumer.commitSync(offsets);
    }

    private CompletableFuture<?> send(ConsumerRecord<String, String> dead) {
        ProducerRecord<String, String> copy = new ProducerRecord<>(Topics.PAYMENT_EVENTS, dead.key(), dead.value());
        for (Header header : dead.headers()) {
            // Spring's own headers hold the old attempt count and error; the replayed record starts fresh.
            if (!header.key().startsWith("kafka_") && !header.key().startsWith("retry_topic-")) {
                copy.headers().add(header);
            }
        }
        return kafkaTemplate.send(copy);
    }
}
