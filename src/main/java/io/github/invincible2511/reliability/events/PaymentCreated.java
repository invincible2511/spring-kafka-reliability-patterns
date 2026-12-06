package io.github.invincible2511.reliability.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Published by the payments service when a payment is accepted. {@code eventId} is assigned once, when the
 * outbox row is written, so every re-delivery of the same event carries the same id.
 */
public record PaymentCreated(
        UUID eventId,
        UUID paymentId,
        String payerAccount,
        String payeeAccount,
        BigDecimal amount,
        String currency,
        Instant occurredAt) {

    public static final String TYPE = "PaymentCreated";
}
