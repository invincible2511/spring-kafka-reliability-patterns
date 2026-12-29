package io.github.invincible2511.reliability.ledger;

import io.github.invincible2511.reliability.events.PaymentCreated;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.ObjectReader;
import tools.jackson.databind.json.JsonMapper;

@Component
class PaymentEventReader {

    private final ObjectReader reader;

    PaymentEventReader(JsonMapper jsonMapper) {
        // Tolerant reader: the producer may add fields without breaking this consumer.
        this.reader = jsonMapper.readerFor(PaymentCreated.class)
                .without(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
    }

    PaymentCreated read(String json) {
        if (json == null || json.isBlank()) {
            throw new InvalidEventException("Payment event has no payload");
        }
        PaymentCreated event;
        try {
            event = reader.readValue(json);
        } catch (JacksonException e) {
            throw new InvalidEventException("Payment event is not valid JSON", e);
        }
        if (event.eventId() == null || event.paymentId() == null || event.payerAccount() == null
                || event.payeeAccount() == null || event.amount() == null || event.currency() == null) {
            throw new InvalidEventException("Payment event is missing required fields");
        }
        if (event.amount().signum() <= 0) {
            throw new InvalidEventException("Payment amount must be positive: " + event.amount());
        }
        return event;
    }
}
