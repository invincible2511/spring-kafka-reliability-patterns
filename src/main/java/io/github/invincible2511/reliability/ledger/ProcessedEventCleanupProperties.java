package io.github.invincible2511.reliability.ledger;

import jakarta.validation.constraints.Positive;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/**
 * @param retention how long an event id is remembered. An event delivered again after this is processed again, so it
 *                  must be longer than the retention of every topic and of the producer's outbox
 * @param interval  delay between runs
 * @param batchSize rows deleted per transaction
 */
@Validated
@ConfigurationProperties("ledger.cleanup")
record ProcessedEventCleanupProperties(
        @DefaultValue("30d") Duration retention,
        @DefaultValue("1h") Duration interval,
        @DefaultValue("1000") @Positive int batchSize) {
}
