"""Shared deterministic PostgreSQL schema, bulk seed, and live CDC mutation workload."""

from __future__ import annotations

from dataclasses import dataclass

SENTINEL_ORDER_ID = 999_999_999


@dataclass(frozen=True)
class Preset:
    name: str
    snapshot_rows: int
    cdc_events: int
    cdc_chunk: int
    kafka_heap: str
    connect_heap: str
    pg_shared_buffers: str


PRESETS: dict[str, Preset] = {
    "smoke": Preset(
        name="smoke",
        snapshot_rows=100_000,
        cdc_events=20_000,
        cdc_chunk=2_000,
        kafka_heap="-Xmx1g -Xms512m",
        connect_heap="-Xmx1536m -Xms512m",
        pg_shared_buffers="256MB",
    ),
    "medium": Preset(
        name="medium",
        snapshot_rows=1_000_000,
        cdc_events=100_000,
        cdc_chunk=5_000,
        kafka_heap="-Xmx2g -Xms1g",
        connect_heap="-Xmx3g -Xms1g",
        pg_shared_buffers="1GB",
    ),
    "prod": Preset(
        name="prod",
        snapshot_rows=10_000_000,
        cdc_events=500_000,
        cdc_chunk=10_000,
        kafka_heap="-Xmx2g -Xms1g",
        connect_heap="-Xmx4g -Xms2g",
        pg_shared_buffers="4GB",
    ),
}

SCHEMA_SQL = """
DROP TABLE IF EXISTS public.bench_orders;
CREATE TABLE public.bench_orders (
    order_id BIGINT PRIMARY KEY,
    account_id BIGINT NOT NULL,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    amount DOUBLE PRECISION NOT NULL,
    fee DOUBLE PRECISION NOT NULL,
    status TEXT NOT NULL,
    note TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);
ALTER TABLE public.bench_orders REPLICA IDENTITY FULL;
DROP PUBLICATION IF EXISTS deltaring_bench_pub;
CREATE PUBLICATION deltaring_bench_pub FOR TABLE public.bench_orders;
"""


def build_seed_sql(snapshot_rows: int) -> str:
    return f"""
INSERT INTO public.bench_orders (order_id, account_id, symbol, side, amount, fee, status, note, created_at)
SELECT
    g AS order_id,
    (g % 50000) + 1 AS account_id,
    (ARRAY['BTC-USD','ETH-USD','SOL-USD','AVAX-USD','LINK-USD','ARB-USD'])[(g % 6) + 1] AS symbol,
    CASE WHEN (g % 2) = 0 THEN 'buy' ELSE 'sell' END AS side,
    ROUND(((g % 10000) * 0.37 + 10.0)::numeric, 2)::double precision AS amount,
    ROUND(((g % 100) * 0.01 + 0.05)::numeric, 2)::double precision AS fee,
    (ARRAY['open','filled','settled'])[(g % 3) + 1] AS status,
    'bench-order-payload-' || lpad((g % 1000000)::text, 7, '0') AS note,
    TIMESTAMP WITH TIME ZONE '2026-01-01 00:00:00+00' + ((g % 8640000) * INTERVAL '1 second') AS created_at
FROM generate_series(1, {snapshot_rows}) AS g;
ANALYZE public.bench_orders;
"""


def build_cdc_workload_sql(snapshot_rows: int, cdc_events: int, chunk: int) -> tuple[str, dict[str, int]]:
    """Generates a deterministic mixed CDC workload (50% INSERT, 30% UPDATE, 20% DELETE) + sentinel."""
    n_ins = cdc_events // 2
    n_upd = min((cdc_events * 3) // 10, snapshot_rows // 2)
    n_del = min(cdc_events - n_ins - n_upd, snapshot_rows - n_upd)
    total_mutations = n_ins + n_upd + n_del + 1  # +1 for deterministic sentinel row

    stmts: list[str] = []
    # 1. Batched INSERTs
    cur = snapshot_rows + 1
    end_ins = snapshot_rows + n_ins
    while cur <= end_ins:
        hi = min(cur + chunk - 1, end_ins)
        stmts.append(
            f"INSERT INTO public.bench_orders (order_id, account_id, symbol, side, amount, fee, status, note, created_at) "
            f"SELECT g, (g % 50000) + 1, "
            f"(ARRAY['BTC-USD','ETH-USD','SOL-USD','AVAX-USD','LINK-USD','ARB-USD'])[(g % 6) + 1], "
            f"CASE WHEN (g % 2) = 0 THEN 'buy' ELSE 'sell' END, "
            f"ROUND(((g % 10000) * 0.41 + 12.5)::numeric, 2)::double precision, "
            f"0.15::double precision, 'filled', "
            f"'cdc-insert-' || lpad((g % 1000000)::text, 7, '0'), "
            f"TIMESTAMP WITH TIME ZONE '2026-06-01 00:00:00+00' + ((g % 86400) * INTERVAL '1 second') "
            f"FROM generate_series({cur}, {hi}) AS g;"
        )
        cur = hi + 1

    # 2. Batched UPDATEs on [1 .. n_upd]
    cur = 1
    while cur <= n_upd:
        hi = min(cur + chunk - 1, n_upd)
        stmts.append(
            f"UPDATE public.bench_orders SET amount = amount + 5.0, status = 'settled' "
            f"WHERE order_id BETWEEN {cur} AND {hi};"
        )
        cur = hi + 1

    # 3. Batched DELETEs on [n_upd + 1 .. n_upd + n_del]
    cur = n_upd + 1
    end_del = n_upd + n_del
    while cur <= end_del:
        hi = min(cur + chunk - 1, end_del)
        stmts.append(f"DELETE FROM public.bench_orders WHERE order_id BETWEEN {cur} AND {hi};")
        cur = hi + 1

    # 4. Final deterministic sentinel row to mark exact WAL tail catch-up
    stmts.append(
        f"INSERT INTO public.bench_orders "
        f"(order_id, account_id, symbol, side, amount, fee, status, note, created_at) VALUES "
        f"({SENTINEL_ORDER_ID}, 0, 'SENTINEL', 'buy', 0.0, 0.0, 'done', 'cdc-sentinel', "
        f"TIMESTAMP WITH TIME ZONE '2026-12-31 00:00:00+00');"
    )

    counts = {
        "inserts": n_ins + 1,
        "updates": n_upd,
        "deletes": n_del,
        "total_mutations": total_mutations,
        "expected_live_rows": snapshot_rows + n_ins + 1 - n_del,
    }
    return "\n".join(stmts) + "\n", counts


PG_ORACLE_SQL = (
    "SELECT COUNT(*), COALESCE(ROUND(SUM(amount)::numeric, 2), 0) "
    "FROM public.bench_orders;"
)

PG_TABLE_BYTES_SQL = "SELECT pg_total_relation_size('public.bench_orders');"

# Fair ClickHouse destination DDL for the Debezium + Kafka Connect baseline
# (uses ReplacingMergeTree + ExtractNewRecordState delete rewrite).
DEBEZIUM_CLICKHOUSE_DDL = """
CREATE TABLE IF NOT EXISTS analytics.bench_orders (
    order_id Int64,
    account_id Int64,
    symbol String,
    side String,
    amount Float64,
    fee Float64,
    status String,
    note String,
    created_at String,
    __op LowCardinality(String) DEFAULT 'c',
    __source_ts_ms Int64 DEFAULT 0,
    __deleted LowCardinality(String) DEFAULT 'false'
)
ENGINE = ReplacingMergeTree(__source_ts_ms)
ORDER BY order_id
SETTINGS non_replicated_deduplication_window = 1000;
"""
