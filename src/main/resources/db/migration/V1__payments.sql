CREATE SCHEMA payments;

CREATE TABLE payments.payment (
    id            uuid PRIMARY KEY,
    payer_account text           NOT NULL,
    payee_account text           NOT NULL,
    amount        numeric(19, 4) NOT NULL CHECK (amount > 0),
    currency      char(3)        NOT NULL,
    created_at    timestamptz    NOT NULL,
    version       bigint         NOT NULL
);

CREATE TABLE payments.outbox_event (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id     uuid        NOT NULL UNIQUE,
    topic        text        NOT NULL,
    message_key  text        NOT NULL,
    event_type   text        NOT NULL,
    payload      jsonb       NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);

-- The relay only scans unpublished rows; a partial index stays small as published rows accumulate.
CREATE INDEX outbox_event_unpublished_idx ON payments.outbox_event (id) WHERE published_at IS NULL;
