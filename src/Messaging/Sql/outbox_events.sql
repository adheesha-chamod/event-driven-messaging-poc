-- Events waiting to be published to SNS, and recently published ones.
-- A row is written when an event is raised (in the same transaction as any
-- business change) and published by the outbox relay once it is due, retrying
-- until SNS accepts it. Published rows are deleted after a retention period.
CREATE TABLE IF NOT EXISTS outbox_events (
    id              VARCHAR(100)  NOT NULL,
    type            VARCHAR(200)  NOT NULL,
    topic           VARCHAR(256)  NOT NULL,
    body            MEDIUMTEXT    NOT NULL,  -- the CloudEvents document, published as is
    created_at      DATETIME(6)   NOT NULL,
    due_at          DATETIME(6)   NOT NULL,  -- when it may first be published (later for a delayed event)
    attempts        INT           NOT NULL DEFAULT 0,
    next_attempt_at DATETIME(6)   NOT NULL,
    sent_at         DATETIME(6)   NULL,
    last_error      VARCHAR(1000) NULL,
    PRIMARY KEY (id),
    KEY ix_outbox_events_pending (sent_at, next_attempt_at)
);
