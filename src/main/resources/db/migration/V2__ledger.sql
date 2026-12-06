CREATE SCHEMA ledger;

CREATE TABLE ledger.account (
    id         text PRIMARY KEY,
    currency   char(3)     NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE ledger.ledger_entry (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payment_id uuid           NOT NULL,
    account_id text           NOT NULL REFERENCES ledger.account (id),
    direction  text           NOT NULL CHECK (direction IN ('DEBIT', 'CREDIT')),
    amount     numeric(19, 4) NOT NULL CHECK (amount > 0),
    currency   char(3)        NOT NULL,
    created_at timestamptz    NOT NULL DEFAULT now()
);

CREATE INDEX ledger_entry_account_idx ON ledger.ledger_entry (account_id);
CREATE INDEX ledger_entry_payment_idx ON ledger.ledger_entry (payment_id);

-- Idempotency record for consumers, written in the same transaction as the side effect it guards.
CREATE TABLE ledger.processed_event (
    consumer     text        NOT NULL,
    event_id     uuid        NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id)
);
