-- Event IDs this consumer has handled, so a redelivered or republished event is
-- handled once. "Processing" rows are a short lease held while a handler runs,
-- so two instances never handle the same event at the same time. Processed rows
-- are deleted after a retention period longer than SQS keeps any message.
CREATE TABLE IF NOT EXISTS processed_events (
    event_id     varchar(100) NOT NULL PRIMARY KEY,
    event_type   varchar(200) NOT NULL,
    status       varchar(16)  NOT NULL,  -- Processing | Processed
    locked_until timestamptz  NULL,
    created_at   timestamptz  NOT NULL,
    processed_at timestamptz  NULL
);

CREATE INDEX IF NOT EXISTS ix_processed_events_processed_at ON processed_events (processed_at);
