CREATE TABLE IF NOT EXISTS products (
    product_id VARCHAR(10) PRIMARY KEY,
    product_name TEXT NOT NULL,
    category TEXT,
    price NUMERIC(10, 2)
);

CREATE TABLE IF NOT EXISTS inventory (
    product_id VARCHAR(10) PRIMARY KEY REFERENCES products(product_id),
    stock INTEGER NOT NULL DEFAULT 0,
    updated_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS orders (
    order_id UUID PRIMARY KEY,
    customer_name TEXT NOT NULL,
    customer_email TEXT,
    product_id VARCHAR(10) REFERENCES products(product_id),
    quantity INTEGER NOT NULL,
    unit_price NUMERIC(10, 2),
    total_price NUMERIC(10, 2),
    status TEXT NOT NULL,           -- 'fulfilled' or 'insufficient_stock'
    created_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS bq_watermark (
    id SERIAL PRIMARY KEY,
    last_order_id TEXT,
    loaded_at TIMESTAMP DEFAULT NOW()
);

-- Seed products
INSERT INTO products (product_id, product_name, category, price) VALUES
    ('P001', 'Laptop',       'Electronics', 12999.00),
    ('P002', 'Headphones',   'Electronics',  1299.00),
    ('P003', 'Keyboard',     'Peripherals',   799.00),
    ('P004', 'Mouse',        'Peripherals',   399.00),
    ('P005', 'Monitor',      'Electronics',  5499.00)
ON CONFLICT DO NOTHING;

-- Seed inventory
INSERT INTO inventory (product_id, stock) VALUES
    ('P001', 10),
    ('P002', 25),
    ('P003', 50),
    ('P004', 50),
    ('P005', 15)
ON CONFLICT DO NOTHING;