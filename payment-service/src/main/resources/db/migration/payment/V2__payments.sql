CREATE TABLE payment (
    id             VARCHAR(64) PRIMARY KEY,
    order_id       VARCHAR(64)  NOT NULL,
    customer_id    VARCHAR(64)  NOT NULL,
    amount         NUMERIC(19,4) NOT NULL,
    currency       VARCHAR(3)   NOT NULL,
    status         VARCHAR(16)  NOT NULL,
    failure_reason VARCHAR(512),
    created_at     TIMESTAMPTZ  NOT NULL,
    version        BIGINT       NOT NULL DEFAULT 0,

    -- Structural guarantee against double-charging. Application-level idempotency can be bypassed
    -- by a bug, a manual replay, or a consumer-group reset; this constraint cannot. When the
    -- failure mode is "charged the customer twice", defence in depth is mandatory.
    CONSTRAINT uq_payment_order UNIQUE (order_id)
);

CREATE INDEX idx_payment_customer ON payment (customer_id, created_at DESC);
