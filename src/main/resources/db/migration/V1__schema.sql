CREATE TABLE IF NOT EXISTS inventory (
    store_id VARCHAR(100) NOT NULL,
    product_id VARCHAR(100) NOT NULL,
    stock BIGINT NOT NULL CHECK (stock >= 0),
    reserved BIGINT NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    sold BIGINT NOT NULL DEFAULT 0 CHECK (sold >= 0),
    event_sequence BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (store_id, product_id),
    CHECK (reserved + sold <= stock)
);

CREATE TABLE IF NOT EXISTS reservations (
    id UUID PRIMARY KEY,
    store_id VARCHAR(100) NOT NULL,
    product_id VARCHAR(100) NOT NULL,
    user_id VARCHAR(200) NOT NULL,
    quantity BIGINT NOT NULL CHECK (quantity > 0),
    status VARCHAR(24) NOT NULL CHECK (status IN ('RESERVED', 'CONFIRMED', 'RELEASED')),
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS reservations_expiry_idx
    ON reservations (expires_at) WHERE status = 'RESERVED';
CREATE INDEX IF NOT EXISTS reservations_user_idx ON reservations (user_id, id);

CREATE TABLE IF NOT EXISTS orders (
    id UUID PRIMARY KEY,
    reservation_id UUID NOT NULL UNIQUE REFERENCES reservations(id),
    store_id VARCHAR(100) NOT NULL,
    product_id VARCHAR(100) NOT NULL,
    user_id VARCHAR(200) NOT NULL,
    quantity BIGINT NOT NULL CHECK (quantity > 0),
    idempotency_key VARCHAR(200) NOT NULL,
    status VARCHAR(32) NOT NULL CHECK (status IN ('PENDING_PAYMENT', 'CONFIRMED', 'CANCELLED')),
    cancel_reason VARCHAR(64),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    payment_deadline TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (user_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS orders_timeout_idx
    ON orders (payment_deadline) WHERE status = 'PENDING_PAYMENT';

CREATE TABLE IF NOT EXISTS outbox (
    outbox_sequence BIGSERIAL UNIQUE,
    id UUID PRIMARY KEY,
    event_type VARCHAR(80) NOT NULL,
    aggregate_id VARCHAR(250) NOT NULL,
    aggregate_sequence BIGINT NOT NULL,
    partition_key VARCHAR(250) NOT NULL,
    correlation_id VARCHAR(100) NOT NULL,
    payload TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS outbox_pending_idx ON outbox (created_at, id) WHERE published_at IS NULL;
CREATE INDEX IF NOT EXISTS outbox_partition_pending_idx
    ON outbox (partition_key, outbox_sequence) WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS consumer_inbox (
    consumer_name VARCHAR(80) NOT NULL,
    event_id UUID NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_name, event_id)
);

CREATE TABLE IF NOT EXISTS catalog_products (
    store_id VARCHAR(100) NOT NULL,
    product_id VARCHAR(100) NOT NULL,
    stock BIGINT NOT NULL,
    reserved BIGINT NOT NULL,
    sold BIGINT NOT NULL,
    available BIGINT NOT NULL,
    event_sequence BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (store_id, product_id)
);

CREATE TABLE IF NOT EXISTS payment_webhooks (
    event_id UUID PRIMARY KEY,
    order_id UUID NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS payment_jobs (
    order_id UUID PRIMARY KEY,
    payment_event_id UUID NOT NULL,
    webhook_event_id UUID NOT NULL UNIQUE,
    callback_status VARCHAR(16) NOT NULL CHECK (callback_status IN ('PAID', 'FAILED')),
    correlation_id VARCHAR(100) NOT NULL,
    status VARCHAR(16) NOT NULL CHECK (status IN ('PENDING', 'PROCESSING', 'COMPLETED', 'DEAD')),
    attempts INTEGER NOT NULL DEFAULT 0,
    available_at TIMESTAMPTZ NOT NULL,
    lease_until TIMESTAMPTZ,
    last_error VARCHAR(160),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS payment_jobs_ready_idx
    ON payment_jobs (available_at, order_id) WHERE status IN ('PENDING', 'PROCESSING');

CREATE TABLE IF NOT EXISTS ops_incidents (
    id BIGSERIAL PRIMARY KEY,
    service_role VARCHAR(40) NOT NULL,
    route VARCHAR(300) NOT NULL,
    status_code INTEGER NOT NULL,
    exception_type VARCHAR(160) NOT NULL,
    correlation_id VARCHAR(100) NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ops_incidents_time_idx ON ops_incidents (occurred_at DESC);
