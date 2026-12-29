package io.github.invincible2511.reliability.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.invincible2511.reliability.support.AbstractIntegrationTest;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

class OutboxBrokenTopicIT extends AbstractIntegrationTest {

    @Autowired
    OutboxRepository outbox;

    @Autowired
    OutboxRelayProperties properties;

    @Autowired
    KafkaAdmin admin;

    @Test
    void moreThanABatchOfEventsForAMissingTopicDoesNotBlockAnotherTopic() {
        String missing = "outbox-missing-test";
        admin.createOrModifyTopics(TopicBuilder.name("outbox-healthy-test").build());
        String healthyKey = "healthy-" + UUID.randomUUID();
        int stuck = properties.batchSize() + 50;
        jdbc.sql("""
                INSERT INTO payments.outbox_event (event_id, topic, message_key, event_type, payload)
                SELECT gen_random_uuid(), ?, 'stuck', 'Test', '{}' FROM generate_series(1, ?)
                """).param(missing).param(stuck).update();
        transactionTemplate.executeWithoutResult(
                status -> outbox.insert(UUID.randomUUID(), "outbox-healthy-test", healthyKey, "Test", "{}", null));
        try {
            topics.awaitRecord("outbox-healthy-test", healthyKey);

            assertThat(outbox.countUnpublished()).isGreaterThanOrEqualTo(stuck);
        } finally {
            jdbc.sql("DELETE FROM payments.outbox_event WHERE topic = ?").param(missing).update();
        }
    }
}
