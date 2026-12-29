package io.github.invincible2511.reliability.ledger;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.github.invincible2511.reliability.events.PaymentCreated;
import io.github.invincible2511.reliability.events.Topics;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;

/**
 * Posts payment events to the ledger.
 *
 * <p>Failures are retried without blocking the partition: the record is re-published to a chain of retry topics
 * ({@code payment-events-retry-0}, {@code -retry-1}, ...) with growing delays and, after the last attempt, to
 * {@code payment-events-dlt}. {@link InvalidEventException} skips the retries because waiting cannot fix it.
 * The price is ordering: while one record waits in a retry topic, later records with the same key go ahead.
 */
@Component
class PaymentEventListener {

    static final String GROUP_ID = "ledger";

    private static final Logger log = LoggerFactory.getLogger(PaymentEventListener.class);

    private final PaymentEventReader reader;
    private final LedgerPostingService postingService;
    private final Counter posted;
    private final Counter duplicates;
    private final Counter deadLettered;

    PaymentEventListener(PaymentEventReader reader, LedgerPostingService postingService, MeterRegistry meterRegistry) {
        this.reader = reader;
        this.postingService = postingService;
        // Registered at startup: an alert on an increase cannot see a counter that first appears with the value 1.
        this.posted = meterRegistry.counter("ledger.events", "outcome", "posted");
        this.duplicates = meterRegistry.counter("ledger.events", "outcome", "duplicate");
        this.deadLettered = meterRegistry.counter("ledger.events.dead.lettered");
    }

    @RetryableTopic(
            attempts = "${ledger.retry.attempts:4}",
            backOff = @BackOff(
                    delayString = "${ledger.retry.initial-delay-ms:1000}",
                    multiplierString = "${ledger.retry.multiplier:2}",
                    maxDelayString = "${ledger.retry.max-delay-ms:30000}"),
            exclude = InvalidEventException.class,
            numPartitions = "3",
            topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE)
    @KafkaListener(topics = Topics.PAYMENT_EVENTS, groupId = GROUP_ID)
    void onPaymentEvent(ConsumerRecord<String, String> record) {
        PaymentCreated payment = reader.read(record.value());
        LedgerPostingService.Outcome outcome = postingService.post(payment);
        if (outcome == LedgerPostingService.Outcome.DUPLICATE) {
            duplicates.increment();
            log.info("Skipped duplicate event {} for payment {}", payment.eventId(), payment.paymentId());
        } else {
            posted.increment();
            log.info("Posted payment {} from {} (event {})", payment.paymentId(), record.topic(), payment.eventId());
        }
    }

    @DltHandler
    void onDeadLetter(ConsumerRecord<String, String> record) {
        deadLettered.increment();
        log.error("Dead-lettered record key={} partition={} offset={} cause={}: {}",
                record.key(), record.partition(), record.offset(),
                header(record, KafkaHeaders.EXCEPTION_CAUSE_FQCN),
                header(record, KafkaHeaders.EXCEPTION_MESSAGE));
    }

    private static String header(ConsumerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), UTF_8);
    }
}
