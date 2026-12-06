package io.github.invincible2511.reliability.outbox;

import java.util.Collection;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jdbc.repository.query.Modifying;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.repository.Repository;

public interface OutboxRepository extends Repository<OutboxEvent, Long> {

    @Modifying
    @Query("""
            INSERT INTO payments.outbox_event (event_id, topic, message_key, event_type, payload)
            VALUES (:eventId, :topic, :messageKey, :eventType, CAST(:payload AS jsonb))
            """)
    void insert(UUID eventId, String topic, String messageKey, String eventType, String payload);

    /**
     * Locks the oldest unpublished rows. Rows already locked by another relay instance are skipped rather than
     * waited on, so several instances can drain the table concurrently without publishing the same row twice
     * at the same time.
     */
    @Query("""
            SELECT id, event_id, topic, message_key, event_type, CAST(payload AS text) AS payload
            FROM payments.outbox_event
            WHERE published_at IS NULL
            ORDER BY id
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """)
    List<OutboxEvent> lockNextBatch(int limit);

    @Modifying
    @Query("UPDATE payments.outbox_event SET published_at = now() WHERE id IN (:ids)")
    int markPublished(Collection<Long> ids);

    @Query("SELECT count(*) FROM payments.outbox_event WHERE published_at IS NULL")
    long countUnpublished();
}
