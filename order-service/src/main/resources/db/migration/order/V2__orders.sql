CREATE TABLE orders (
    id             VARCHAR(64) PRIMARY KEY,
    customer_id    VARCHAR(64)  NOT NULL,
    total_amount   NUMERIC(19,4) NOT NULL,
    currency       VARCHAR(3)   NOT NULL,
    status         VARCHAR(32)  NOT NULL,
    reservation_id VARCHAR(64),
    payment_id     VARCHAR(64),
    failure_reason VARCHAR(512),
    created_at     TIMESTAMPTZ  NOT NULL,
    updated_at     TIMESTAMPTZ  NOT NULL,
    version        BIGINT       NOT NULL DEFAULT 0
);

CREATE TABLE order_line (
    order_id   VARCHAR(64) NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
    sku        VARCHAR(64) NOT NULL,
    quantity   INT         NOT NULL,
    unit_price NUMERIC(19,4) NOT NULL
);

CREATE INDEX idx_order_line_order ON order_line (order_id);
CREATE INDEX idx_orders_customer ON orders (customer_id, created_at DESC);

-- Supports finding sagas stuck mid-flight (a monitoring/reconciliation query). Partial index so it
-- stays small: the vast majority of rows are in a terminal state and are irrelevant here.
CREATE INDEX idx_orders_in_flight ON orders (status, updated_at)
    WHERE status IN ('PENDING', 'INVENTORY_RESERVED', 'COMPENSATING');
