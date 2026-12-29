package io.github.invincible2511.reliability.outbox;

import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

@Component
public class OutboxWriter {

    static final String TRACE_PARENT = "traceparent";

    private final OutboxRepository repository;
    private final JsonMapper jsonMapper;
    private final Tracer tracer;
    private final Propagator propagator;

    public OutboxWriter(
            OutboxRepository repository, JsonMapper jsonMapper, Tracer tracer, Propagator propagator) {
        this.repository = repository;
        this.jsonMapper = jsonMapper;
        this.tracer = tracer;
        this.propagator = propagator;
    }

    /**
     * Records an event to be published. MANDATORY propagation makes it impossible to write an outbox row outside
     * the business transaction it belongs to, which is the whole point of the pattern.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void append(UUID eventId, String topic, String key, String eventType, Object payload) {
        repository.insert(eventId, topic, key, eventType, toJson(payload), currentTraceParent());
    }

    /** The relay publishes later on another thread, so the trace has to travel with the row. */
    private String currentTraceParent() {
        TraceContext context = tracer.currentTraceContext().context();
        if (context == null) {
            return null;
        }
        Map<String, String> headers = new HashMap<>();
        propagator.inject(context, headers, Map::put);
        return headers.get(TRACE_PARENT);
    }

    private String toJson(Object payload) {
        try {
            return jsonMapper.writeValueAsString(payload);
        } catch (JacksonException e) {
            throw new IllegalArgumentException("Event payload is not serialisable: " + payload.getClass(), e);
        }
    }
}
