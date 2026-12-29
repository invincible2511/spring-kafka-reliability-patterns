package io.github.invincible2511.reliability.support;

import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

/**
 * Reads topics from the beginning without joining a consumer group, so it observes every record (including ones
 * the application has already consumed) without affecting the application's offsets.
 */
public final class TopicReader implements AutoCloseable {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    private final KafkaConsumer<String, String> consumer;
    private final Set<String> assignedTopics = new HashSet<>();
    private final List<ConsumerRecord<String, String>> seen = new ArrayList<>();

    TopicReader(String bootstrapServers) {
        this.consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false),
                new StringDeserializer(), new StringDeserializer());
    }

    public ConsumerRecord<String, String> awaitRecord(String topic, String key) {
        return await().atMost(TIMEOUT).until(
                () -> records(topic, key).stream().findFirst().orElse(null), record -> record != null);
    }

    /** Everything on the topic for this key, read up to the end offsets as of this call. */
    public List<ConsumerRecord<String, String>> records(String topic, String key) {
        assign(topic);
        Map<TopicPartition, Long> endOffsets = consumer.endOffsets(consumer.assignment());
        await().atMost(TIMEOUT).until(() -> {
            consumer.poll(Duration.ofMillis(100)).forEach(seen::add);
            return endOffsets.entrySet().stream().allMatch(e -> consumer.position(e.getKey()) >= e.getValue());
        });
        return seen.stream()
                .filter(r -> r.topic().equals(topic) && key.equals(r.key()))
                .toList();
    }

    private void assign(String topic) {
        if (!assignedTopics.add(topic)) {
            return;
        }
        List<PartitionInfo> partitions = await().atMost(TIMEOUT)
                .until(() -> consumer.partitionsFor(topic), infos -> infos != null && !infos.isEmpty());
        List<TopicPartition> wanted = new ArrayList<>(consumer.assignment());
        List<TopicPartition> added = partitions.stream()
                .map(p -> new TopicPartition(p.topic(), p.partition()))
                .toList();
        wanted.addAll(added);
        consumer.assign(wanted);
        consumer.seekToBeginning(added);
    }

    @Override
    public void close() {
        consumer.close(CloseOptions.timeout(Duration.ofSeconds(1)));
    }
}
