package io.github.invincible2511.reliability.ledger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.invincible2511.reliability.events.PaymentCreated;
import io.github.invincible2511.reliability.events.Topics;
import io.github.invincible2511.reliability.support.AbstractIntegrationTest;
import java.time.Duration;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.KafkaHeaders;

class RetryAndDeadLetterIT extends AbstractIntegrationTest {

    private static final String RETRY_0 = Topics.PAYMENT_EVENTS + "-retry-0";
    private static final String RETRY_1 = Topics.PAYMENT_EVENTS + "-retry-1";
    private static final String RETRY_2 = Topics.PAYMENT_EVENTS + "-retry-2";
    private static final String DLT = Topics.PAYMENT_EVENTS + "-dlt";

    @Test
    void transientFailureIsRetriedThreeTimesThenDeadLettered() throws Exception {
        PaymentCreated event = paymentEvent("ACC-1001", "ACC-MISSING-" + UUID.randomUUID(), "15.00", "USD");
        String key = publish(event);

        ConsumerRecord<String, String> deadLetter = topics.awaitRecord(DLT, key);

        assertThat(topics.records(RETRY_0, key)).hasSize(1);
        assertThat(topics.records(RETRY_1, key)).hasSize(1);
        assertThat(topics.records(RETRY_2, key)).hasSize(1);
        assertThat(header(deadLetter, KafkaHeaders.EXCEPTION_CAUSE_FQCN))
                .isEqualTo(AccountNotFoundException.class.getName());
        assertThat(deadLetter.value()).isEqualTo(objectMapper.writeValueAsString(event));
        assertThat(ledgerEntryCount(event.paymentId())).isZero();
        assertThat(jdbc.sql("SELECT count(*) FROM ledger.processed_event WHERE event_id = ?")
                .param(event.eventId()).query(Integer.class).single())
                .as("the idempotency record rolls back with the failed attempt")
                .isZero();
    }

    @Test
    void poisonMessageSkipsRetriesAndGoesStraightToTheDeadLetterTopic() throws Exception {
        String key = UUID.randomUUID().toString();
        kafkaTemplate.send(Topics.PAYMENT_EVENTS, key, "{not json").get();

        ConsumerRecord<String, String> deadLetter = topics.awaitRecord(DLT, key);

        assertThat(topics.records(RETRY_0, key)).isEmpty();
        assertThat(header(deadLetter, KafkaHeaders.EXCEPTION_CAUSE_FQCN))
                .isEqualTo(InvalidEventException.class.getName());
    }

    @Test
    void eventSucceedsOnALaterAttemptOnceTheMissingAccountExists() throws Exception {
        String lateAccount = "ACC-LATE-" + UUID.randomUUID();
        PaymentCreated event = paymentEvent("ACC-1001", lateAccount, "9.99", "USD");
        String key = publish(event);

        topics.awaitRecord(RETRY_0, key);
        jdbc.sql("INSERT INTO ledger.account (id, currency) VALUES (?, 'USD')").param(lateAccount).update();

        await().atMost(Duration.ofSeconds(30)).until(() -> ledgerEntryCount(event.paymentId()) == 2);
        assertThat(topics.records(DLT, key)).isEmpty();
    }

    private String publish(PaymentCreated event) throws Exception {
        String key = event.paymentId().toString();
        kafkaTemplate.send(Topics.PAYMENT_EVENTS, key, objectMapper.writeValueAsString(event)).get();
        return key;
    }

    private static String header(ConsumerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value());
    }
}
