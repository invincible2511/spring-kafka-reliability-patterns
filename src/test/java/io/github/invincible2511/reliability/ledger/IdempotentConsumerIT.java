package io.github.invincible2511.reliability.ledger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.invincible2511.reliability.events.PaymentCreated;
import io.github.invincible2511.reliability.events.Topics;
import io.github.invincible2511.reliability.support.AbstractIntegrationTest;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.web.servlet.client.RestTestClient;

class IdempotentConsumerIT extends AbstractIntegrationTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @Autowired
    RestTestClient http;

    @Test
    void sameEventDeliveredTwiceIsPostedOnce() throws Exception {
        PaymentCreated event = paymentEvent("ACC-1001", "ACC-1002", "30.00", "USD");
        String json = jsonMapper.writeValueAsString(event);
        double duplicatesBefore = duplicates();

        kafkaTemplate.send(Topics.PAYMENT_EVENTS, event.paymentId().toString(), json).get();
        kafkaTemplate.send(Topics.PAYMENT_EVENTS, event.paymentId().toString(), json).get();

        await().atMost(TIMEOUT).until(() -> duplicates() > duplicatesBefore);
        assertThat(ledgerEntryCount(event.paymentId())).isEqualTo(2);
        assertThat(jdbc.sql("SELECT count(*) FROM ledger.processed_event WHERE event_id = ?")
                .param(event.eventId()).query(Integer.class).single()).isEqualTo(1);
    }

    @Test
    void outboxRedeliveryAfterAnUnconfirmedPublishDoesNotDoublePost() {
        Map<?, ?> created = http.post().uri("/payments").body(Map.of(
                "payerAccount", "ACC-1001", "payeeAccount", "ACC-1002", "amount", "7.25", "currency", "USD"))
                .exchange()
                .expectStatus().isCreated()
                .expectBody(Map.class).returnResult().getResponseBody();
        UUID paymentId = UUID.fromString((String) created.get("id"));
        await().atMost(TIMEOUT).until(() -> ledgerEntryCount(paymentId) == 2);
        double duplicatesBefore = duplicates();

        // What the relay does if it crashes after Kafka acknowledged but before its transaction committed.
        jdbc.sql("UPDATE payments.outbox_event SET published_at = NULL WHERE message_key = ?")
                .param(paymentId.toString()).update();

        await().atMost(TIMEOUT).until(() -> duplicates() > duplicatesBefore);
        assertThat(ledgerEntryCount(paymentId)).isEqualTo(2);
        http.get().uri("/ledger/accounts/ACC-1002").exchange()
                .expectStatus().isOk()
                .expectBody().jsonPath("$.balance").exists();
    }

    @Test
    void postingIsBalanced() throws Exception {
        PaymentCreated event = paymentEvent("ACC-1002", "ACC-1001", "5.00", "USD");
        kafkaTemplate.send(Topics.PAYMENT_EVENTS, event.paymentId().toString(),
                jsonMapper.writeValueAsString(event)).get();

        await().atMost(TIMEOUT).until(() -> ledgerEntryCount(event.paymentId()) == 2);
        BigDecimal net = jdbc.sql("""
                        SELECT SUM(CASE WHEN direction = 'CREDIT' THEN amount ELSE -amount END)
                        FROM ledger.ledger_entry WHERE payment_id = ?
                        """)
                .param(event.paymentId()).query(BigDecimal.class).single();
        assertThat(net).isZero();
    }

    private double duplicates() {
        return counterValue("ledger.events", "outcome", "duplicate");
    }
}
