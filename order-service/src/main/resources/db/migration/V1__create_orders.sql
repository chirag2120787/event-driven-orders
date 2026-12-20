CREATE TABLE orders
(
    id                  UUID PRIMARY KEY,
    customer_id         VARCHAR(255)   NOT NULL,
    amount              NUMERIC(19, 2) NOT NULL CHECK (amount > 0),
    currency            VARCHAR(3)     NOT NULL,
    status              VARCHAR(16)    NOT NULL,
    cancellation_reason VARCHAR(255),
    created_at          TIMESTAMPTZ    NOT NULL,
    updated_at          TIMESTAMPTZ    NOT NULL,
    version             BIGINT         NOT NULL
);

CREATE INDEX idx_orders_customer_id ON orders (customer_id);
