package io.github.invincible2511.reliability.ledger;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Forgets event ids that are too old to be delivered again. */
@Component
class ProcessedEventCleanup {

    private static final Logger log = LoggerFactory.getLogger(ProcessedEventCleanup.class);

    private final ProcessedEventRepository repository;
    private final ProcessedEventCleanupProperties properties;

    ProcessedEventCleanup(ProcessedEventRepository repository, ProcessedEventCleanupProperties properties) {
        this.repository = repository;
        this.properties = properties;
    }

    @Scheduled(initialDelayString = "1m", fixedDelayString = "${ledger.cleanup.interval:1h}")
    void deleteOldRows() {
        int total = 0;
        int deleted;
        do {
            deleted = repository.deleteProcessedBefore(properties.retention().toSeconds(), properties.batchSize());
            total += deleted;
        } while (deleted == properties.batchSize());
        if (total > 0) {
            log.info("Deleted {} processed-event rows older than {}", total, properties.retention());
        }
    }
}
