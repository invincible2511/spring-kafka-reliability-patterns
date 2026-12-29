package io.github.invincible2511.reliability.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import io.github.invincible2511.reliability.support.AbstractIntegrationTest;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.testcontainers.kafka.KafkaContainer;

/** The producer already knows the topic, so a send succeeds locally and only the acknowledgement never comes. */
@TestPropertySource(properties = "outbox.relay.enabled=false")
class OutboxFrozenBrokerIT extends AbstractIntegrationTest {

    private static final String TOPIC = "outbox-frozen-test";

    @Autowired
    OutboxRepository outbox;

    @Autowired
    OutboxRelayProperties properties;

    @Autowired
    PlatformTransactionManager transactionManager;

    @Autowired
    KafkaAdmin admin;

    @Autowired
    KafkaContainer kafka;

    @Test
    void aBrokerThatStopsAnsweringDoesNotHoldTheRowLocksForLongAndLosesNothing() {
        admin.createOrModifyTopics(TopicBuilder.name(TOPIC).build());
        jdbc.sql("DELETE FROM payments.outbox_event").update();
        var relay = new OutboxRelay(outbox, kafkaTemplate, transactionManager, properties, new SimpleMeterRegistry());
        insertOne();
        assertThat(relay.relayBatch()).isEqualTo(1);

        insertOne();
        kafka.getDockerClient().pauseContainerCmd(kafka.getContainerId()).exec();
        try {
            long start = System.nanoTime();
            Throwable failure = catchThrowable(relay::relayBatch);
            Duration locked = Duration.ofNanos(System.nanoTime() - start);

            assertThat(failure).isInstanceOf(OutboxRelayException.class);
            assertThat(locked).isLessThan(Duration.ofSeconds(20));
            assertThat(outbox.countUnpublished()).isEqualTo(1);
        } finally {
            kafka.getDockerClient().unpauseContainerCmd(kafka.getContainerId()).exec();
        }
    }

    private void insertOne() {
        transactionTemplate.executeWithoutResult(
                status -> outbox.insert(UUID.randomUUID(), TOPIC, "key", "Test", "{}", null));
    }
}
