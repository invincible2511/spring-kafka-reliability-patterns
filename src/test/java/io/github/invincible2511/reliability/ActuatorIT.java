package io.github.invincible2511.reliability;

import static org.awaitility.Awaitility.await;

import io.github.invincible2511.reliability.support.AbstractIntegrationTest;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.web.servlet.client.RestTestClient;

class ActuatorIT extends AbstractIntegrationTest {

    @Autowired
    RestTestClient http;

    @Test
    void healthIsUp() {
        http.get().uri("/actuator/health").exchange()
                .expectStatus().isOk()
                .expectBody().jsonPath("$.status").isEqualTo("UP");
    }

    @Test
    void exposesOutboxBacklogAndConsumerLag() {
        http.get().uri("/actuator/metrics/outbox.events.pending").exchange().expectStatus().isOk();
        // Kafka client metrics are registered once the consumer has fetched.
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> http.get()
                .uri("/actuator/metrics/kafka.consumer.fetch.manager.records.lag.max").exchange()
                .expectStatus().isOk());
    }
}
