package io.github.invincible2511.reliability.ledger;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Publishes how many dead letters nobody has replayed yet, which stays above zero until someone acts. */
@Component
class DeadLetterBacklog {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterBacklog.class);

    private final DeadLetterReplay replay;
    private volatile double waiting = Double.NaN;

    DeadLetterBacklog(DeadLetterReplay replay, MeterRegistry meterRegistry) {
        this.replay = replay;
        Gauge.builder("ledger.dead.letters.waiting", this, backlog -> backlog.waiting)
                .description("Dead-lettered records not yet replayed")
                .register(meterRegistry);
    }

    @Scheduled(fixedDelayString = "${ledger.dead-letters.count-interval:30s}")
    void refresh() {
        try {
            waiting = replay.countWaiting();
        } catch (RuntimeException e) {
            waiting = Double.NaN;
            log.warn("Could not count the dead letters", e);
        }
    }
}
