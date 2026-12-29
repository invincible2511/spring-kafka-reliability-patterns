package io.github.invincible2511.reliability.support;

import io.github.invincible2511.reliability.events.PaymentCreated;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails;
import org.springframework.boot.resttestclient.autoconfigure.AutoConfigureRestTestClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Testcontainers;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "outbox.relay.poll-interval=100ms",
                "ledger.retry.initial-delay-ms=500",
                "ledger.retry.multiplier=2",
                "ledger.retry.max-delay-ms=5000"
        })
@AutoConfigureRestTestClient
@Import(TestcontainersConfiguration.class)
@Testcontainers(disabledWithoutDocker = true)
public abstract class AbstractIntegrationTest {

    @Autowired
    protected JdbcClient jdbc;

    @Autowired
    protected TransactionTemplate transactionTemplate;

    @Autowired
    protected KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    protected JsonMapper jsonMapper;

    @Autowired
    protected MeterRegistry meterRegistry;

    @Autowired
    private KafkaConnectionDetails kafkaConnectionDetails;

    protected TopicReader topics;

    @BeforeEach
    void openTopicReader() {
        topics = new TopicReader(String.join(",", kafkaConnectionDetails.getBootstrapServers()));
    }

    @AfterEach
    void closeTopicReader() {
        topics.close();
    }

    protected static PaymentCreated paymentEvent(String payer, String payee, String amount, String currency) {
        return new PaymentCreated(UUID.randomUUID(), UUID.randomUUID(), payer, payee, new BigDecimal(amount),
                currency, Instant.now());
    }

    protected int ledgerEntryCount(UUID paymentId) {
        return jdbc.sql("SELECT count(*) FROM ledger.ledger_entry WHERE payment_id = ?")
                .param(paymentId).query(Integer.class).single();
    }

    protected double counterValue(String name, String... tags) {
        Counter counter = meterRegistry.find(name).tags(tags).counter();
        return counter == null ? 0 : counter.count();
    }
}
