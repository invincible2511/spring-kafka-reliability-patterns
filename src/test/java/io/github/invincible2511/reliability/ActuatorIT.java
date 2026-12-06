package io.github.invincible2511.reliability;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.invincible2511.reliability.support.AbstractIntegrationTest;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;

class ActuatorIT extends AbstractIntegrationTest {

    @Autowired
    TestRestTemplate http;

    @Test
    void healthIsUp() {
        assertThat(http.getForObject("/actuator/health", Map.class)).containsEntry("status", "UP");
    }

    @Test
    void exposesOutboxBacklogAndConsumerLag() {
        assertThat(http.getForEntity("/actuator/metrics/outbox.events.pending", Map.class).getStatusCode())
                .isEqualTo(HttpStatus.OK);
        // Kafka client metrics are registered once the consumer has fetched.
        await().atMost(Duration.ofSeconds(30)).until(() -> http
                .getForEntity("/actuator/metrics/kafka.consumer.fetch.manager.records.lag.max", Map.class)
                .getStatusCode() == HttpStatus.OK);
    }
}
