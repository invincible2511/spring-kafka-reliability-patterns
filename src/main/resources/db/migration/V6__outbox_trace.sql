-- W3C trace context of the request that wrote the event, so the trace continues in the consumer.
ALTER TABLE payments.outbox_event ADD COLUMN trace_parent text;
