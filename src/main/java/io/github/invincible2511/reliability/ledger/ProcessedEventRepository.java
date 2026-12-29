package io.github.invincible2511.reliability.ledger;

import java.util.UUID;
import org.springframework.data.jdbc.repository.query.Modifying;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.repository.Repository;

interface ProcessedEventRepository extends Repository<ProcessedEvent, UUID> {

    /**
     * Returns {@code false} if this consumer already processed the event. A concurrent insert of the same key
     * blocks on the primary key until the other transaction ends, so two deliveries racing each other (for
     * example during a rebalance) still produce exactly one winner.
     */
    @Modifying
    @Query("""
            INSERT INTO ledger.processed_event (consumer, event_id)
            VALUES (:consumer, :eventId)
            ON CONFLICT DO NOTHING
            """)
    boolean markProcessed(String consumer, UUID eventId);

    @Modifying
    @Query("""
            DELETE FROM ledger.processed_event WHERE (consumer, event_id) IN (
                SELECT consumer, event_id FROM ledger.processed_event
                WHERE processed_at < now() - make_interval(secs => :ageInSeconds)
                LIMIT :limit
                FOR UPDATE SKIP LOCKED)
            """)
    int deleteProcessedBefore(long ageInSeconds, int limit);
}
