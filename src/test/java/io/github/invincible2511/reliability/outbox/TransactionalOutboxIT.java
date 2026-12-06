package io.github.invincible2511.reliability.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import io.github.invincible2511.reliability.events.PaymentCreated;
import io.github.invincible2511.reliability.events.Topics;
import io.github.invincible2511.reliability.payments.CreatePaymentRequest;
import io.github.invincible2511.reliability.payments.Payment;
import io.github.invincible2511.reliability.payments.PaymentService;
import io.github.invincible2511.reliability.support.AbstractIntegrationTest;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.IllegalTransactionStateException;

class TransactionalOutboxIT extends AbstractIntegrationTest {

    @Autowired
    PaymentService paymentService;

    @Autowired
    OutboxWriter outboxWriter;

    @Test
    void committedPaymentIsPublishedWithTheEventIdStoredInTheOutbox() throws Exception {
        Payment payment = paymentService.accept(request());
        String key = payment.id().toString();

        ConsumerRecord<String, String> record = topics.awaitRecord(Topics.PAYMENT_EVENTS, key);

        UUID storedEventId = jdbc.sql("SELECT event_id FROM payments.outbox_event WHERE message_key = ?")
                .param(key).query(UUID.class).single();
        PaymentCreated published = objectMapper.readValue(record.value(), PaymentCreated.class);
        assertThat(published.eventId()).isEqualTo(storedEventId);
        assertThat(published.paymentId()).isEqualTo(payment.id());
        assertThat(new String(record.headers().lastHeader(OutboxRelay.EVENT_ID_HEADER).value()))
                .isEqualTo(storedEventId.toString());

        await().atMost(Duration.ofSeconds(10)).until(() -> jdbc
                .sql("SELECT published_at IS NOT NULL FROM payments.outbox_event WHERE message_key = ?")
                .param(key).query(Boolean.class).single());
    }

    @Test
    void rolledBackPaymentLeavesNoOutboxRowAndIsNeverPublished() {
        AtomicReference<UUID> rolledBack = new AtomicReference<>();

        assertThatThrownBy(() -> transactionTemplate.executeWithoutResult(status -> {
            rolledBack.set(paymentService.accept(request()).id());
            throw new IllegalStateException("failure after the payment and outbox rows were written");
        })).isInstanceOf(IllegalStateException.class);

        String key = rolledBack.get().toString();
        assertThat(rowCount("payments.payment", "id = ?", rolledBack.get())).isZero();
        assertThat(rowCount("payments.outbox_event", "message_key = ?", key)).isZero();

        // Once a later payment has been relayed, the relay has polled since the rollback.
        Payment later = paymentService.accept(request());
        topics.awaitRecord(Topics.PAYMENT_EVENTS, later.id().toString());
        assertThat(topics.records(Topics.PAYMENT_EVENTS, key)).isEmpty();
    }

    @Test
    void outboxCannotBeWrittenOutsideATransaction() {
        assertThatThrownBy(() -> outboxWriter.append(UUID.randomUUID(), Topics.PAYMENT_EVENTS, "k", "Test", "{}"))
                .isInstanceOf(IllegalTransactionStateException.class);
    }

    private int rowCount(String table, String where, Object param) {
        return jdbc.sql("SELECT count(*) FROM " + table + " WHERE " + where)
                .param(param).query(Integer.class).single();
    }

    private static CreatePaymentRequest request() {
        return new CreatePaymentRequest("ACC-1001", "ACC-1002", new BigDecimal("12.50"), "USD");
    }
}
