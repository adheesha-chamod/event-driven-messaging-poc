-- Events waiting to be published to SNS, and recently published ones.
-- A row is written when an event is raised (in the same transaction as any
-- business change) and published by the outbox relay once it is due, retrying
-- until SNS accepts it. Published rows are deleted after a retention period.
CREATE TABLE IF NOT EXISTS outbox_events (
    id              varchar(100)  NOT NULL PRIMARY KEY,
    type            varchar(200)  NOT NULL,
    topic           varchar(256)  NOT NULL,
    body            text          NOT NULL,  -- the CloudEvents document, published as is
    created_at      timestamptz   NOT NULL,
    due_at          timestamptz   NOT NULL,  -- when it may first be published (later for a delayed event)
    attempts        integer       NOT NULL DEFAULT 0,
    next_attempt_at timestamptz   NOT NULL,
    sent_at         timestamptz   NULL,
    last_error      varchar(1000) NULL,
    idempotency_key varchar(200)  NULL,  -- the client's Idempotency-Key, when the request had one
    request_hash    char(64)      NULL   -- SHA-256 of that request, to refuse the key for a different one
);

-- The relay's query: unsent rows that are due. Partial, so it stays small.
CREATE INDEX IF NOT EXISTS ix_outbox_events_pending ON outbox_events (next_attempt_at) WHERE sent_at IS NULL;

-- One event per idempotency key and event type: a retried request finds the first one.
CREATE UNIQUE INDEX IF NOT EXISTS ux_outbox_events_idempotency_key
    ON outbox_events (type, idempotency_key) WHERE idempotency_key IS NOT NULL;

-- The clean-up of published rows.
CREATE INDEX IF NOT EXISTS ix_outbox_events_sent ON outbox_events (sent_at) WHERE sent_at IS NOT NULL;
