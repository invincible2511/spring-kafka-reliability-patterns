package io.github.invincible2511.reliability.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Deletes old published rows. Waiting and rejected rows are kept, however old they are. */
@Component
class OutboxCleanup {

    private static final Logger log = LoggerFactory.getLogger(OutboxCleanup.class);

    private final OutboxRepository repository;
    private final OutboxCleanupProperties properties;

    OutboxCleanup(OutboxRepository repository, OutboxCleanupProperties properties) {
        this.repository = repository;
        this.properties = properties;
    }

    @Scheduled(initialDelayString = "1m", fixedDelayString = "${outbox.cleanup.interval:1h}")
    void deleteOldRows() {
        int total = 0;
        int deleted;
        do {
            deleted = repository.deletePublishedBefore(properties.retention().toSeconds(), properties.batchSize());
            total += deleted;
        } while (deleted == properties.batchSize());
        if (total > 0) {
            log.info("Deleted {} published outbox rows older than {}", total, properties.retention());
        }
    }
}
