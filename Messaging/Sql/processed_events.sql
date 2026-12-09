-- Event IDs this consumer has handled, so a redelivered or republished event is
-- handled once. "Processing" rows are a short lease held while a handler runs,
-- so two instances never handle the same event at the same time. Processed rows
-- are deleted after a retention period longer than SQS keeps any message.
CREATE TABLE IF NOT EXISTS processed_events (
    event_id     VARCHAR(100) NOT NULL,
    event_type   VARCHAR(200) NOT NULL,
    status       VARCHAR(16)  NOT NULL,  -- Processing | Processed
    locked_until DATETIME(6)  NULL,
    created_at   DATETIME(6)  NOT NULL,
    processed_at DATETIME(6)  NULL,
    PRIMARY KEY (event_id),
    KEY ix_processed_events_processed_at (processed_at)
);
