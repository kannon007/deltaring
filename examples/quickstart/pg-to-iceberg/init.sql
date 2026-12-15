-- Seed table for the 3-minute PostgreSQL -> Apache Iceberg v2 Quickstart.
CREATE TABLE IF NOT EXISTS public.orders (
    order_id BIGINT PRIMARY KEY,
    symbol TEXT NOT NULL,
    amount DOUBLE PRECISION NOT NULL,
    status TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Required for exact UPDATE/DELETE CDC replication to Iceberg v2.
ALTER TABLE public.orders REPLICA IDENTITY FULL;

CREATE PUBLICATION deltaring_pub FOR TABLE public.orders;

INSERT INTO public.orders (order_id, symbol, amount, status) VALUES
    (1, 'BTC-USD', 1250.50, 'filled'),
    (2, 'ETH-USD', 420.00, 'open'),
    (3, 'SOL-USD', 88.25, 'filled');
