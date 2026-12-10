-- The newest version of each entity (such as a booking) this consumer has
-- handled, so a handler can skip an event older than one it already acted on.
-- Rows not updated for longer than SQS keeps any message are deleted.
CREATE TABLE IF NOT EXISTS entity_versions (
    entity_key varchar(200) NOT NULL PRIMARY KEY,  -- such as "booking:ABC123"
    version    bigint       NOT NULL,
    updated_at timestamptz  NOT NULL
);

CREATE INDEX IF NOT EXISTS ix_entity_versions_updated_at ON entity_versions (updated_at);
