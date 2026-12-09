CREATE TABLE stock_item (
    sku       VARCHAR(64) PRIMARY KEY,
    available INT    NOT NULL,
    reserved  INT    NOT NULL DEFAULT 0,
    version   BIGINT NOT NULL DEFAULT 0,

    -- The core business invariant, enforced by the database rather than only by application code.
    -- Any bug that would oversell is converted into a loud constraint violation instead of a
    -- silent negative stock level that nobody notices until fulfilment fails.
    CONSTRAINT chk_stock_non_negative CHECK (available >= 0 AND reserved >= 0)
);

CREATE TABLE reservation (
    id         VARCHAR(64) PRIMARY KEY,
    order_id   VARCHAR(64) NOT NULL,
    status     VARCHAR(16) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,

    -- One reservation per order: a replay cannot create a second hold.
    CONSTRAINT uq_reservation_order UNIQUE (order_id)
);

CREATE TABLE reservation_line (
    reservation_id VARCHAR(64) NOT NULL REFERENCES reservation (id) ON DELETE CASCADE,
    sku            VARCHAR(64) NOT NULL,
    quantity       INT         NOT NULL
);

CREATE INDEX idx_reservation_line_res ON reservation_line (reservation_id);
