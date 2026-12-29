-- Let the clean-up jobs find old rows without scanning the tables.
CREATE INDEX outbox_event_published_at_idx ON payments.outbox_event (published_at) WHERE published_at IS NOT NULL;
CREATE INDEX processed_event_processed_at_idx ON ledger.processed_event (processed_at);
