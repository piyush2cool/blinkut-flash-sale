CREATE TABLE IF NOT EXISTS stores (
    store_id VARCHAR(100) PRIMARY KEY,
    name VARCHAR(200) NOT NULL,
    latitude DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180)
);

INSERT INTO stores (store_id, name, latitude, longitude) VALUES
    ('store-1', 'Indiranagar Dark Store', 12.9784, 77.6408),
    ('store-2', 'Koramangala Dark Store', 12.9352, 77.6245),
    ('store-3', 'HSR Layout Dark Store', 12.9116, 77.6389),
    ('store-4', 'Whitefield Dark Store', 12.9698, 77.7500),
    ('store-5', 'Malleshwaram Dark Store', 13.0031, 77.5643)
ON CONFLICT (store_id) DO NOTHING;

CREATE INDEX IF NOT EXISTS orders_velocity_idx
    ON orders (store_id, product_id, updated_at) WHERE status = 'CONFIRMED';
