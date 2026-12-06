package io.github.invincible2511.reliability.outbox;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
class OutboxMetricsConfiguration {

    /** A growing backlog means the relay is down or Kafka is unreachable; this is the outbox's main alert signal. */
    @Bean
    MeterBinder outboxBacklogGauge(OutboxRepository repository) {
        return registry -> Gauge.builder("outbox.events.pending", repository, OutboxRepository::countUnpublished)
                .description("Outbox rows not yet published to Kafka")
                .register(registry);
    }
}
