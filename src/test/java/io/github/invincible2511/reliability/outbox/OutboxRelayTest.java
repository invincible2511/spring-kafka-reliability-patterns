package io.github.invincible2511.reliability.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.transaction.PlatformTransactionManager;

class OutboxRelayTest {

    private final OutboxRepository repository = mock(OutboxRepository.class);
    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
    private final PlatformTransactionManager transactionManager = mock(PlatformTransactionManager.class);
    private final SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();

    private OutboxRelay relay;

    @BeforeEach
    void setUp() {
        var properties = new OutboxRelayProperties(true, 10, Duration.ofMillis(500), Duration.ofSeconds(1));
        relay = new OutboxRelay(repository, kafkaTemplate, transactionManager, properties, meterRegistry);
    }

    @Test
    void marksTheBatchPublishedOnlyAfterEveryRecordIsAcknowledged() {
        OutboxEvent first = event(1L);
        OutboxEvent second = event(2L);
        when(repository.lockNextBatch(10)).thenReturn(List.of(first, second));
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(acked());

        int published = relay.relayBatch();

        assertThat(published).isEqualTo(2);
        verify(repository).markPublished(List.of(1L, 2L));
        verify(transactionManager).commit(any());
        assertThat(meterRegistry.counter("outbox.events.published").count()).isEqualTo(2.0);
    }

    @Test
    void sendsTopicKeyPayloadAndEventIdHeaderFromTheRow() {
        OutboxEvent row = event(7L);
        when(repository.lockNextBatch(10)).thenReturn(List.of(row));
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(acked());

        relay.relayBatch();

        @SuppressWarnings("unchecked")
        ArgumentCaptor<ProducerRecord<String, String>> sent = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(sent.capture());
        ProducerRecord<String, String> record = sent.getValue();
        assertThat(record.topic()).isEqualTo(row.topic());
        assertThat(record.key()).isEqualTo(row.messageKey());
        assertThat(record.value()).isEqualTo(row.payload());
        assertThat(new String(record.headers().lastHeader(OutboxRelay.EVENT_ID_HEADER).value()))
                .isEqualTo(row.eventId().toString());
    }

    @Test
    void leavesTheBatchUnpublishedAndRollsBackWhenAnySendFails() {
        when(repository.lockNextBatch(10)).thenReturn(List.of(event(1L), event(2L)));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(acked())
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker unavailable")));

        assertThatThrownBy(relay::relayBatch).isInstanceOf(OutboxRelayException.class);

        verify(repository, never()).markPublished(anyCollection());
        verify(transactionManager).rollback(any());
        verify(transactionManager, never()).commit(any());
    }

    @Test
    void doesNothingWhenTheOutboxIsEmpty() {
        when(repository.lockNextBatch(anyInt())).thenReturn(List.of());

        assertThat(relay.relayBatch()).isZero();

        verify(kafkaTemplate, never()).send(any(ProducerRecord.class));
        verify(repository, never()).markPublished(anyCollection());
    }

    @Test
    void scheduledRunSwallowsFailuresSoTheNextPollCanRetry() {
        when(repository.lockNextBatch(anyInt())).thenThrow(new IllegalStateException("database unavailable"));

        relay.relayPending();

        verify(repository, never()).markPublished(anyCollection());
    }

    private static OutboxEvent event(long id) {
        UUID eventId = UUID.randomUUID();
        return new OutboxEvent(id, eventId, "payment-events", "key-" + id, "PaymentCreated",
                "{\"eventId\":\"" + eventId + "\"}");
    }

    private static CompletableFuture<SendResult<String, String>> acked() {
        return CompletableFuture.completedFuture(null);
    }
}
