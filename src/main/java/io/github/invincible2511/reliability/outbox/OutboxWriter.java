package io.github.invincible2511.reliability.outbox;

import java.util.UUID;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

@Component
public class OutboxWriter {

    private final OutboxRepository repository;
    private final JsonMapper jsonMapper;

    public OutboxWriter(OutboxRepository repository, JsonMapper jsonMapper) {
        this.repository = repository;
        this.jsonMapper = jsonMapper;
    }

    /**
     * Records an event to be published. MANDATORY propagation makes it impossible to write an outbox row outside
     * the business transaction it belongs to, which is the whole point of the pattern.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void append(UUID eventId, String topic, String key, String eventType, Object payload) {
        repository.insert(eventId, topic, key, eventType, toJson(payload));
    }

    private String toJson(Object payload) {
        try {
            return jsonMapper.writeValueAsString(payload);
        } catch (JacksonException e) {
            throw new IllegalArgumentException("Event payload is not serialisable: " + payload.getClass(), e);
        }
    }
}
