package io.github.invincible2511.reliability.ledger;

import java.util.UUID;
import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Table;

@Table(schema = "ledger", name = "processed_event")
record ProcessedEvent(@Id UUID eventId, String consumer) {
}
