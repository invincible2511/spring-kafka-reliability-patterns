package io.github.invincible2511.reliability.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import io.github.invincible2511.reliability.support.AbstractIntegrationTest;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.PlatformTransactionManager;

/** Uses the application's own producer settings, pointed at a port where nothing listens. */
@TestPropertySource(properties = "outbox.relay.enabled=false")
class OutboxKafkaDownIT extends AbstractIntegrationTest {

    @Autowired
    OutboxRepository outbox;

    @Autowired
    ProducerFactory<?, ?> applicationProducers;

    @Autowired
    PlatformTransactionManager transactionManager;

    @Test
    void anUnreachableKafkaDoesNotHoldTheRowLocksForLongAndLosesNothing() {
        jdbc.sql("DELETE FROM payments.outbox_event").update();
        transactionTemplate.executeWithoutResult(status -> {
            for (int i = 0; i < 3; i++) {
                outbox.insert(UUID.randomUUID(), "test-topic", "key-" + i, "Test", "{}", null);
            }
        });
        Map<String, Object> config = new HashMap<>(applicationProducers.getConfigurationProperties());
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:1");
        var producers = new DefaultKafkaProducerFactory<String, String>(config);
        try {
            var relay = new OutboxRelay(outbox, new KafkaTemplate<>(producers), transactionManager,
                    new OutboxRelayProperties(true, 10, Duration.ofMillis(500), Duration.ofSeconds(2),
                            Duration.ofSeconds(5)),
                    new SimpleMeterRegistry());

            long start = System.nanoTime();
            Throwable failure = catchThrowable(relay::relayBatch);
            Duration locked = Duration.ofNanos(System.nanoTime() - start);

            assertThat(failure).isInstanceOf(OutboxRelayException.class);
            assertThat(locked).isLessThan(Duration.ofSeconds(15));
            assertThat(outbox.countUnpublished()).isEqualTo(3);
        } finally {
            producers.destroy();
        }
    }
}
