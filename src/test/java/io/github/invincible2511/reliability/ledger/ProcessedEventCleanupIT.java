package io.github.invincible2511.reliability.ledger;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.invincible2511.reliability.support.AbstractIntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

class ProcessedEventCleanupIT extends AbstractIntegrationTest {

    @Autowired
    ProcessedEventCleanup cleanup;

    @Test
    void forgetsOnlyEventIdsOlderThanTheRetention() {
        insert("cleanup-old", 1500, 31);
        insert("cleanup-recent", 1, 29);

        cleanup.deleteOldRows();

        assertThat(jdbc.sql("SELECT consumer FROM ledger.processed_event WHERE consumer LIKE 'cleanup-%'")
                .query(String.class).list()).containsExactly("cleanup-recent");
    }

    private void insert(String consumer, int rows, int ageInDays) {
        jdbc.sql("""
                INSERT INTO ledger.processed_event (consumer, event_id, processed_at)
                SELECT ?, gen_random_uuid(), now() - make_interval(days => ?) FROM generate_series(1, ?)
                """).param(consumer).param(ageInDays).param(rows).update();
    }
}
