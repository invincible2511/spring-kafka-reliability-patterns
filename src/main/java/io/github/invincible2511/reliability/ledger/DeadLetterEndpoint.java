package io.github.invincible2511.reliability.ledger;

import java.util.Map;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.WriteOperation;
import org.springframework.stereotype.Component;

/** {@code POST /actuator/deadletters}, with a JSON body: {@code {}} or {@code {"limit": 10}}. */
@Component
@Endpoint(id = "deadletters")
class DeadLetterEndpoint {

    private static final int DEFAULT_LIMIT = 100;

    private final DeadLetterReplay replay;

    DeadLetterEndpoint(DeadLetterReplay replay) {
        this.replay = replay;
    }

    @WriteOperation
    Map<String, Integer> replay(@Nullable Integer limit) {
        return Map.of("replayed", replay.replay(limit == null ? DEFAULT_LIMIT : limit));
    }
}
