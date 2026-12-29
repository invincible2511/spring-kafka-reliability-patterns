package io.github.invincible2511.reliability.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.invincible2511.reliability.support.AbstractIntegrationTest;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

class OutboxRejectedEventIT extends AbstractIntegrationTest {

    private static final String TOPIC = "outbox-rejection-test";

    @Autowired
    OutboxRepository outbox;

    @Autowired
    KafkaAdmin admin;

    @Test
    void anEventKafkaRefusesIsSetAsideAndTheEventsBehindItArePublished() {
        admin.createOrModifyTopics(TopicBuilder.name(TOPIC).build());
        String tooLarge = "too-large-" + UUID.randomUUID();
        String behind = "behind-" + UUID.randomUUID();
        transactionTemplate.executeWithoutResult(status -> {
            // Over the producer's max.request.size of 1 MiB.
            outbox.insert(UUID.randomUUID(), TOPIC, tooLarge, "Test", "{\"v\":\"" + "x".repeat(1_100_000) + "\"}", null);
            outbox.insert(UUID.randomUUID(), TOPIC, behind, "Test", "{}", null);
        });

        topics.awaitRecord(TOPIC, behind);

        assertThat(topics.records(TOPIC, tooLarge)).isEmpty();
        assertThat(jdbc.sql("""
                        SELECT rejection_reason FROM payments.outbox_event
                        WHERE message_key = ? AND rejected_at IS NOT NULL AND published_at IS NULL
                        """)
                .param(tooLarge).query(String.class).single())
                .contains("RecordTooLargeException");
        assertThat(meterRegistry.get("outbox.events.rejected").gauge().value()).isEqualTo(1.0);
    }
}
