package io.github.invincible2511.reliability.ledger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import io.github.invincible2511.reliability.events.PaymentCreated;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

class PaymentEventReaderTest {

    private final ObjectMapper objectMapper = JsonMapper.builder().findAndAddModules().build();
    private final PaymentEventReader reader = new PaymentEventReader(objectMapper);

    @Test
    void readsWhatThePaymentsServiceWrites() throws Exception {
        PaymentCreated event = new PaymentCreated(UUID.randomUUID(), UUID.randomUUID(), "ACC-1001", "ACC-1002",
                new BigDecimal("10.50"), "USD", Instant.parse("2026-01-01T00:00:00Z"));

        assertThat(reader.read(objectMapper.writeValueAsString(event))).isEqualTo(event);
    }

    @Test
    void ignoresFieldsItDoesNotKnow() throws Exception {
        String json = objectMapper.writeValueAsString(new PaymentCreated(UUID.randomUUID(), UUID.randomUUID(),
                "ACC-1001", "ACC-1002", BigDecimal.ONE, "USD", Instant.now()));

        PaymentCreated event = reader.read(json.replaceFirst("\\{", "{\"addedLater\":true,"));

        assertThat(event.payerAccount()).isEqualTo("ACC-1001");
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {
            "not json",
            "{\"eventId\":\"6f1c1c52-8a54-4a43-9f1e-1f2b5a0c9d11\"}",
            "{\"eventId\":\"6f1c1c52-8a54-4a43-9f1e-1f2b5a0c9d11\",\"paymentId\":\"0b6b3c55-2b8e-4c2e-a0c4-3f0a1c9e2d10\","
                    + "\"payerAccount\":\"A\",\"payeeAccount\":\"B\",\"amount\":-5,\"currency\":\"USD\"}"
    })
    void rejectsPayloadsThatCanNeverBeProcessed(String payload) {
        assertThatThrownBy(() -> reader.read(payload)).isInstanceOf(InvalidEventException.class);
    }
}
