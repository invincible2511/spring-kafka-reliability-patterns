package io.github.invincible2511.reliability.outbox;

import jakarta.validation.constraints.Positive;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/**
 * @param enabled      whether this instance runs the relay; turn it off on instances that should only write
 * @param batchSize    rows locked and published per transaction
 * @param pollInterval delay between polls when the outbox is drained
 * @param sendTimeout  time budget for sending a batch and waiting for its acknowledgements. A send that is already
 *                     blocked can add up to the producer's {@code max.block.ms}
 * @param retryDelay   how long a topic is left out after a batch in which nothing got through to it
 */
@Validated
@ConfigurationProperties("outbox.relay")
public record OutboxRelayProperties(
        @DefaultValue("true") boolean enabled,
        @DefaultValue("100") @Positive int batchSize,
        @DefaultValue("500ms") Duration pollInterval,
        @DefaultValue("10s") Duration sendTimeout,
        @DefaultValue("5s") Duration retryDelay) {
}
