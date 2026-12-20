CREATE TABLE outbox_messages
(
    id           UUID PRIMARY KEY,
    topic        VARCHAR(255) NOT NULL,
    message_key  VARCHAR(255) NOT NULL,
    event_type   VARCHAR(255) NOT NULL,
    payload      JSONB        NOT NULL,
    created_at   TIMESTAMPTZ  NOT NULL,
    published_at TIMESTAMPTZ
);

-- The relay only ever looks at unpublished rows; keep that index tiny.
CREATE INDEX idx_outbox_messages_unpublished ON outbox_messages (created_at, id) WHERE published_at IS NULL;
CREATE INDEX idx_outbox_messages_published_at ON outbox_messages (published_at) WHERE published_at IS NOT NULL;
