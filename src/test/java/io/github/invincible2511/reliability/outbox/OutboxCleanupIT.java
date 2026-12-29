package io.github.invincible2511.reliability.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.invincible2511.reliability.support.AbstractIntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.TestPropertySource;

@TestPropertySource(properties = "outbox.relay.enabled=false")
class OutboxCleanupIT extends AbstractIntegrationTest {

    @Autowired
    OutboxCleanup cleanup;

    @Test
    void deletesOnlyOldPublishedRowsAcrossSeveralBatches() {
        jdbc.sql("DELETE FROM payments.outbox_event").update();
        insert("old-published", 1500, "now() - interval '8 days'", "NULL");
        insert("recent-published", 1, "now() - interval '6 days'", "NULL");
        insert("old-waiting", 1, "NULL", "NULL");
        insert("old-rejected", 1, "NULL", "now() - interval '1 year'");

        cleanup.deleteOldRows();

        assertThat(jdbc.sql("SELECT message_key FROM payments.outbox_event").query(String.class).list())
                .containsExactlyInAnyOrder("recent-published", "old-waiting", "old-rejected");
    }

    private void insert(String key, int rows, String publishedAt, String rejectedAt) {
        jdbc.sql("""
                INSERT INTO payments.outbox_event
                    (event_id, topic, message_key, event_type, payload, created_at, published_at, rejected_at)
                SELECT gen_random_uuid(), 'test-topic', ?, 'Test', '{}', now() - interval '1 year', %s, %s
                FROM generate_series(1, ?)
                """.formatted(publishedAt, rejectedAt)).param(key).param(rows).update();
    }
}
