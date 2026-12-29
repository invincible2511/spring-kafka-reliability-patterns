package io.github.invincible2511.reliability.outbox;

import java.util.UUID;
import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Table;

@Table(schema = "payments", name = "outbox_event")
public record OutboxEvent(
        @Id Long id,
        UUID eventId,
        String topic,
        String messageKey,
        String eventType,
        String payload,
        String traceParent) {
}
