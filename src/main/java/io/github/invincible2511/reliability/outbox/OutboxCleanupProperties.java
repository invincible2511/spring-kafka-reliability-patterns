package io.github.invincible2511.reliability.outbox;

import jakarta.validation.constraints.Positive;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/**
 * @param retention how long published rows are kept
 * @param interval  delay between runs
 * @param batchSize rows deleted per transaction
 */
@Validated
@ConfigurationProperties("outbox.cleanup")
public record OutboxCleanupProperties(
        @DefaultValue("7d") Duration retention,
        @DefaultValue("1h") Duration interval,
        @DefaultValue("1000") @Positive int batchSize) {
}
