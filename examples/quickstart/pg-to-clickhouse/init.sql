-- Seed table for the 3-minute PostgreSQL -> ClickHouse CollapsingMergeTree Quickstart.
CREATE TABLE IF NOT EXISTS public.orders (
    order_id BIGINT PRIMARY KEY,
    symbol TEXT NOT NULL,
    amount DOUBLE PRECISION NOT NULL,
    status TEXT NOT NULL
);

-- Required so UPDATE/DELETE events carry full before-images for CollapsingMergeTree (-1/+1).
ALTER TABLE public.orders REPLICA IDENTITY FULL;

CREATE PUBLICATION deltaring_ch_pub FOR TABLE public.orders;

INSERT INTO public.orders (order_id, symbol, amount, status) VALUES
    (1, 'BTC-USD', 1250.50, 'filled'),
    (2, 'ETH-USD', 420.00, 'open'),
    (3, 'SOL-USD', 88.25, 'filled');
