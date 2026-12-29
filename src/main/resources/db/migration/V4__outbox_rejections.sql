-- V4 and V5 build indexes, which blocks writes to these tables meanwhile. On large tables, create the indexes by hand
-- with CREATE INDEX CONCURRENTLY instead. Stop relays older than this version first: they ignore rejected_at.

-- An event Kafka refuses for good is set aside here instead of blocking the events behind it.
ALTER TABLE payments.outbox_event
    ADD COLUMN rejected_at      timestamptz,
    ADD COLUMN rejection_reason text;

DROP INDEX payments.outbox_event_unpublished_idx;
CREATE INDEX outbox_event_unpublished_idx ON payments.outbox_event (id)
    WHERE published_at IS NULL AND rejected_at IS NULL;
CREATE INDEX outbox_event_rejected_idx ON payments.outbox_event (id) WHERE rejected_at IS NOT NULL;
