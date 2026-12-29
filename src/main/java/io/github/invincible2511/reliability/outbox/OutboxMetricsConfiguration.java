package io.github.invincible2511.reliability.outbox;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
class OutboxMetricsConfiguration {

    @Bean
    MeterBinder outboxBacklogGauge(OutboxRepository repository) {
        return registry -> Gauge.builder("outbox.events.pending", repository, OutboxRepository::countUnpublished)
                .description("Outbox rows not yet published to Kafka")
                .register(registry);
    }

    /** An old event means the relay is down or Kafka is unreachable; this is the outbox's main alert signal. */
    @Bean
    MeterBinder outboxOldestAgeGauge(OutboxRepository repository) {
        return registry -> Gauge
                .builder("outbox.events.oldest.age", repository, OutboxRepository::oldestUnpublishedAgeInSeconds)
                .baseUnit("seconds")
                .description("Age of the oldest outbox row not yet published to Kafka")
                .register(registry);
    }

    /** Anything above zero needs a person: these events are not retried. */
    @Bean
    MeterBinder outboxRejectedGauge(OutboxRepository repository) {
        return registry -> Gauge.builder("outbox.events.rejected", repository, OutboxRepository::countRejected)
                .description("Outbox rows Kafka refused, set aside until someone fixes them")
                .register(registry);
    }
}
