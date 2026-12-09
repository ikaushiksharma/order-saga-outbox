-- Infrastructure tables required by every service in the pipeline.

CREATE TABLE outbox (
    event_id       UUID PRIMARY KEY,
    aggregate_type VARCHAR(64)  NOT NULL,
    aggregate_id   VARCHAR(128) NOT NULL,
    event_type     VARCHAR(128) NOT NULL,
    topic          VARCHAR(128) NOT NULL,
    payload        TEXT         NOT NULL,
    status         VARCHAR(16)  NOT NULL,
    created_at     TIMESTAMPTZ  NOT NULL,
    published_at   TIMESTAMPTZ,
    attempts       INT          NOT NULL DEFAULT 0,
    last_error     VARCHAR(1024),
    version        BIGINT       NOT NULL DEFAULT 0
);

-- The poller's only hot query is "oldest PENDING rows first". A PARTIAL index (WHERE status =
-- 'PENDING') keeps the index small and hot: it contains only unpublished rows, so it does not grow
-- with the millions of PUBLISHED rows awaiting cleanup. This is the difference between an index
-- scan that stays in cache and one that does not.
CREATE INDEX idx_outbox_pending ON outbox (created_at) WHERE status = 'PENDING';

-- Supports the cleanup job without scanning the whole table.
CREATE INDEX idx_outbox_published_at ON outbox (published_at) WHERE status = 'PUBLISHED';

CREATE TABLE processed_message (
    consumer_group VARCHAR(128) NOT NULL,
    event_id       UUID         NOT NULL,
    processed_at   TIMESTAMPTZ  NOT NULL,
    -- The composite PK IS the deduplication mechanism. Concurrent consumers racing on the same
    -- event resolve the race here, at the storage layer, rather than in application code.
    PRIMARY KEY (consumer_group, event_id)
);

CREATE INDEX idx_processed_message_at ON processed_message (processed_at);
