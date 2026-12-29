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
            INSERT INTO payments.outbox_event (event_id, topic, message_key, event_type, payload, trace_parent)
            VALUES (:eventId, :topic, :messageKey, :eventType, CAST(:payload AS jsonb), :traceParent)
            """)
    void insert(UUID eventId, String topic, String messageKey, String eventType, String payload, String traceParent);

    /**
     * Locks the oldest rows waiting to be published. Rows already locked by another relay instance are skipped rather than
     * waited on, so several instances can drain the table concurrently without publishing the same row twice
     * at the same time.
     */
    @Query("""
            SELECT id, event_id, topic, message_key, event_type, CAST(payload AS text) AS payload,
                   trace_parent
            FROM payments.outbox_event
            WHERE published_at IS NULL AND rejected_at IS NULL AND topic <> ALL (:pausedTopics)
            ORDER BY id
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """)
    List<OutboxEvent> lockNextBatch(int limit, String[] pausedTopics);

    @Modifying
    @Query("UPDATE payments.outbox_event SET published_at = now() WHERE id IN (:ids)")
    int markPublished(Collection<Long> ids);

    @Modifying
    @Query("UPDATE payments.outbox_event SET rejected_at = now(), rejection_reason = :reason WHERE id = :id")
    int markRejected(long id, String reason);

    @Query("SELECT count(*) FROM payments.outbox_event WHERE published_at IS NULL AND rejected_at IS NULL")
    long countUnpublished();

    @Modifying
    @Query("""
            DELETE FROM payments.outbox_event WHERE id IN (
                SELECT id FROM payments.outbox_event
                WHERE published_at < now() - make_interval(secs => :ageInSeconds)
                LIMIT :limit
                FOR UPDATE SKIP LOCKED)
            """)
    int deletePublishedBefore(long ageInSeconds, int limit);

    @Query("""
            SELECT COALESCE((
                SELECT EXTRACT(EPOCH FROM now() - created_at) FROM payments.outbox_event
                WHERE published_at IS NULL AND rejected_at IS NULL
                ORDER BY id LIMIT 1), 0)
            """)
    double oldestUnpublishedAgeInSeconds();

    @Query("SELECT count(*) FROM payments.outbox_event WHERE rejected_at IS NOT NULL")
    long countRejected();
}
