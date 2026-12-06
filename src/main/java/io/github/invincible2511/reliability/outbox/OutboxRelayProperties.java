package io.github.invincible2511.reliability.outbox;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * @param enabled      whether this instance runs the relay; turn it off on instances that should only write
 * @param batchSize    rows locked and published per transaction
 * @param pollInterval delay between polls when the outbox is drained
 * @param sendTimeout  how long a batch waits for Kafka acknowledgements before rolling back
 */
@ConfigurationProperties("outbox.relay")
public record OutboxRelayProperties(
        @DefaultValue("true") boolean enabled,
        @DefaultValue("100") int batchSize,
        @DefaultValue("500ms") Duration pollInterval,
        @DefaultValue("30s") Duration sendTimeout) {
}
