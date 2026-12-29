package io.github.invincible2511.reliability.ledger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.invincible2511.reliability.events.PaymentCreated;
import io.github.invincible2511.reliability.events.Topics;
import io.github.invincible2511.reliability.support.AbstractIntegrationTest;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.stream.StreamSupport;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.client.RestTestClient;

class DeadLetterReplayIT extends AbstractIntegrationTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @Autowired
    RestTestClient http;

    @Autowired
    DeadLetterReplay replay;

    @Test
    void aReplayedEventIsPostedOnceTheCauseIsFixedAndIsNotReplayedAgain() throws Exception {
        String account = "ACC-LATE-" + UUID.randomUUID();
        PaymentCreated event = paymentEvent("ACC-1001", account, "12.00", "USD");
        String key = event.paymentId().toString();
        var record = new ProducerRecord<>(Topics.PAYMENT_EVENTS, key, jsonMapper.writeValueAsString(event));
        record.headers().add("eventId", event.eventId().toString().getBytes());
        kafkaTemplate.send(record).get();
        topics.awaitRecord(DeadLetterReplay.DEAD_LETTER_TOPIC, key);
        jdbc.sql("INSERT INTO ledger.account (id, currency) VALUES (?, 'USD')").param(account).update();

        http.post().uri("/actuator/deadletters").contentType(MediaType.APPLICATION_JSON).body("{}").exchange()
                .expectStatus().isOk()
                .expectBody().jsonPath("$.replayed").isNumber();

        await().atMost(TIMEOUT).until(() -> ledgerEntryCount(event.paymentId()) == 2);
        replay.replay(100);
        List<ConsumerRecord<String, String>> sent = topics.records(Topics.PAYMENT_EVENTS, key);
        assertThat(sent).as("the original and one replay").hasSize(2);
        assertThat(sent.get(1).value()).isEqualTo(sent.get(0).value());
        assertThat(StreamSupport.stream(sent.get(1).headers().spliterator(), false).map(Header::key))
                .contains("eventId")
                .noneMatch(name -> name.startsWith("kafka_") || name.startsWith("retry_topic-"));
    }

    @Test
    void aRecordThatFailsAgainReturnsToTheDeadLetterTopicOncePerReplay() throws Exception {
        String key = "still-broken-" + UUID.randomUUID();
        kafkaTemplate.send(Topics.PAYMENT_EVENTS, key, "{not json").get();
        topics.awaitRecord(DeadLetterReplay.DEAD_LETTER_TOPIC, key);

        replay.replay(100);

        await().atMost(TIMEOUT).until(() -> topics.records(DeadLetterReplay.DEAD_LETTER_TOPIC, key).size() == 2);
        assertThat(topics.records(Topics.PAYMENT_EVENTS, key)).hasSize(2);
    }

    @Test
    void theLimitIsRespected() throws Exception {
        for (int i = 0; i < 3; i++) {
            String key = "limit-" + UUID.randomUUID();
            kafkaTemplate.send(Topics.PAYMENT_EVENTS, key, "{not json").get();
            topics.awaitRecord(DeadLetterReplay.DEAD_LETTER_TOPIC, key);
        }

        // Records other tests left broken can be waiting too.
        assertThat(replay.countWaiting()).isGreaterThanOrEqualTo(3);

        assertThat(replay.replay(2)).isEqualTo(2);
    }
}
