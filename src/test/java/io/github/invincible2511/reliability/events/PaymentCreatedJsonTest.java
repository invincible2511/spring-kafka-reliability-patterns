package io.github.invincible2511.reliability.events;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.json.JsonTest;
import tools.jackson.databind.json.JsonMapper;

/** Consumers depend on this format, so a changed default in the JSON library must not change it unnoticed. */
@JsonTest
class PaymentCreatedJsonTest {

    @Autowired
    JsonMapper jsonMapper;

    @Test
    void payloadFormatIsStable() {
        PaymentCreated event = new PaymentCreated(
                UUID.fromString("6f1c1c52-8a54-4a43-9f1e-1f2b5a0c9d11"),
                UUID.fromString("0b6b3c55-2b8e-4c2e-a0c4-3f0a1c9e2d10"),
                "ACC-1001", "ACC-1002", new BigDecimal("25.00"), "USD", Instant.parse("2026-01-01T00:00:00.123456Z"));

        assertThat(jsonMapper.writeValueAsString(event)).isEqualTo("{"
                + "\"eventId\":\"6f1c1c52-8a54-4a43-9f1e-1f2b5a0c9d11\","
                + "\"paymentId\":\"0b6b3c55-2b8e-4c2e-a0c4-3f0a1c9e2d10\","
                + "\"payerAccount\":\"ACC-1001\","
                + "\"payeeAccount\":\"ACC-1002\","
                + "\"amount\":25.00,"
                + "\"currency\":\"USD\","
                + "\"occurredAt\":\"2026-01-01T00:00:00.123456Z\"}");
    }
}
