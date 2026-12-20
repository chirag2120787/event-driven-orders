CREATE TABLE payments
(
    id             UUID PRIMARY KEY,
    order_id       UUID           NOT NULL UNIQUE,
    amount         NUMERIC(19, 2) NOT NULL,
    currency       VARCHAR(3)     NOT NULL,
    status         VARCHAR(16)    NOT NULL,
    failure_reason VARCHAR(255),
    created_at     TIMESTAMPTZ    NOT NULL
);
