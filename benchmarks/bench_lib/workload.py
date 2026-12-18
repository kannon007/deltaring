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


def multi_table_names(n_tables: int) -> list[str]:
    return [f"bench_orders_{i:02d}" for i in range(1, n_tables + 1)]


def build_multi_schema_sql(n_tables: int) -> str:
    names = multi_table_names(n_tables)
    stmts: list[str] = ["DROP PUBLICATION IF EXISTS deltaring_bench_pub;"]
    for t in names:
        stmts.append(f"DROP TABLE IF EXISTS public.{t};")
        stmts.append(
            f"CREATE TABLE public.{t} ("
            "order_id BIGINT PRIMARY KEY, account_id BIGINT NOT NULL, symbol TEXT NOT NULL, "
            "side TEXT NOT NULL, amount DOUBLE PRECISION NOT NULL, fee DOUBLE PRECISION NOT NULL, "
            "status TEXT NOT NULL, note TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL);"
        )
        stmts.append(f"ALTER TABLE public.{t} REPLICA IDENTITY FULL;")
    pub_tables = ", ".join(f"public.{t}" for t in names)
    stmts.append(f"CREATE PUBLICATION deltaring_bench_pub FOR TABLE {pub_tables};")
    return "\n".join(stmts) + "\n"


def build_multi_seed_sql(n_tables: int, total_rows: int) -> tuple[str, int, int]:
    per_table = max(total_rows // max(n_tables, 1), 100)
    actual_total = per_table * n_tables
    stmts: list[str] = []
    for idx, t in enumerate(multi_table_names(n_tables), start=1):
        stmts.append(
            f"INSERT INTO public.{t} (order_id, account_id, symbol, side, amount, fee, status, note, created_at) "
            f"SELECT g, ((g + {idx}) % 50000) + 1, "
            f"(ARRAY['BTC-USD','ETH-USD','SOL-USD','AVAX-USD','LINK-USD','ARB-USD'])[((g + {idx}) % 6) + 1], "
            f"CASE WHEN (g % 2) = 0 THEN 'buy' ELSE 'sell' END, "
            f"ROUND((((g + {idx}) % 10000) * 0.37 + 10.0)::numeric, 2)::double precision, "
            f"ROUND(((g % 100) * 0.01 + 0.05)::numeric, 2)::double precision, "
            f"(ARRAY['open','filled','settled'])[(g % 3) + 1], "
            f"'bench-multi-{idx:02d}-' || lpad((g % 1000000)::text, 7, '0'), "
            f"TIMESTAMP WITH TIME ZONE '2026-01-01 00:00:00+00' + ((g % 8640000) * INTERVAL '1 second') "
            f"FROM generate_series(1, {per_table}) AS g;"
        )
        stmts.append(f"ANALYZE public.{t};")
    return "\n".join(stmts) + "\n", actual_total, per_table


def build_multi_cdc_workload_sql(
    n_tables: int,
    per_table_rows: int,
    total_cdc_events: int,
    chunk: int,
) -> tuple[str, dict[str, int]]:
    """Generates an interleaved multi-table mixed CDC workload across all `n_tables` tables."""
    names = multi_table_names(n_tables)
    per_table_cdc = max(total_cdc_events // max(n_tables, 1), 20)
    per_ins = per_table_cdc // 2
    per_upd = min((per_table_cdc * 3) // 10, per_table_rows // 2)
    per_del = min(per_table_cdc - per_ins - per_upd, per_table_rows - per_upd)
    per_chunk = max(min(chunk // max(n_tables, 1), 500), 50)

    stmts: list[str] = []
    # Interleave rounds across all tables so every CDC poll batch exercises multi-table parallelism.
    rounds = max((per_ins + per_chunk - 1) // per_chunk, 1)
    for r in range(rounds):
        ins_lo = per_table_rows + 1 + r * per_chunk
        ins_hi = min(per_table_rows + per_ins, ins_lo + per_chunk - 1)
        upd_lo = 1 + r * per_chunk
        upd_hi = min(per_upd, upd_lo + per_chunk - 1)
        del_lo = per_upd + 1 + r * per_chunk
        del_hi = min(per_upd + per_del, del_lo + per_chunk - 1)
        for idx, t in enumerate(names, start=1):
            if ins_lo <= ins_hi:
                stmts.append(
                    f"INSERT INTO public.{t} (order_id, account_id, symbol, side, amount, fee, status, note, created_at) "
                    f"SELECT g, ((g + {idx}) % 50000) + 1, "
                    f"(ARRAY['BTC-USD','ETH-USD','SOL-USD','AVAX-USD','LINK-USD','ARB-USD'])[((g + {idx}) % 6) + 1], "
                    f"CASE WHEN (g % 2) = 0 THEN 'buy' ELSE 'sell' END, "
                    f"ROUND((((g + {idx}) % 10000) * 0.41 + 12.5)::numeric, 2)::double precision, "
                    f"0.15::double precision, 'filled', "
                    f"'cdc-multi-{idx:02d}-' || lpad((g % 1000000)::text, 7, '0'), "
                    f"TIMESTAMP WITH TIME ZONE '2026-06-01 00:00:00+00' + ((g % 86400) * INTERVAL '1 second') "
                    f"FROM generate_series({ins_lo}, {ins_hi}) AS g;"
                )
            if upd_lo <= upd_hi:
                stmts.append(
                    f"UPDATE public.{t} SET amount = amount + 5.0, status = 'settled' "
                    f"WHERE order_id BETWEEN {upd_lo} AND {upd_hi};"
                )
            if del_lo <= del_hi:
                stmts.append(
                    f"DELETE FROM public.{t} WHERE order_id BETWEEN {del_lo} AND {del_hi};"
                )

    # Flush tail remaining updates/deletes if per_upd or per_del exceeded rounds * per_chunk.
    rem_upd_lo = 1 + rounds * per_chunk
    rem_del_lo = per_upd + 1 + rounds * per_chunk
    for t in names:
        if rem_upd_lo <= per_upd:
            stmts.append(
                f"UPDATE public.{t} SET amount = amount + 5.0, status = 'settled' "
                f"WHERE order_id BETWEEN {rem_upd_lo} AND {per_upd};"
            )
        if rem_del_lo <= per_upd + per_del:
            stmts.append(
                f"DELETE FROM public.{t} WHERE order_id BETWEEN {rem_del_lo} AND {per_upd + per_del};"
            )

    # Deterministic sentinel row per table to verify exact catch-up across all N tables/topics.
    for t in names:
        stmts.append(
            f"INSERT INTO public.{t} "
            f"(order_id, account_id, symbol, side, amount, fee, status, note, created_at) VALUES "
            f"({SENTINEL_ORDER_ID}, 0, 'SENTINEL', 'buy', 0.0, 0.0, 'done', 'cdc-sentinel', "
            f"TIMESTAMP WITH TIME ZONE '2026-12-31 00:00:00+00');"
        )

    total_mutations = (per_ins + per_upd + per_del + 1) * n_tables
    expected_live_rows = (per_table_rows + per_ins + 1 - per_del) * n_tables
    counts = {
        "inserts": (per_ins + 1) * n_tables,
        "updates": per_upd * n_tables,
        "deletes": per_del * n_tables,
        "total_mutations": total_mutations,
        "expected_live_rows": expected_live_rows,
    }
    return "\n".join(stmts) + "\n", counts


def build_multi_pg_oracle_sql(n_tables: int) -> str:
    unions = " UNION ALL ".join(
        f"SELECT COUNT(*) AS c, COALESCE(SUM(amount), 0) AS s FROM public.{t}"
        for t in multi_table_names(n_tables)
    )
    return f"SELECT SUM(c), COALESCE(ROUND(SUM(s)::numeric, 2), 0) FROM ({unions}) AS u;"


def build_multi_pg_table_bytes_sql(n_tables: int) -> str:
    expr = " + ".join(f"pg_total_relation_size('public.{t}')" for t in multi_table_names(n_tables))
    return f"SELECT {expr};"


def build_multi_debezium_ch_ddl(n_tables: int) -> str:
    ddls: list[str] = []
    for t in multi_table_names(n_tables):
        ddls.append(
            f"CREATE TABLE IF NOT EXISTS analytics.{t} ("
            "order_id Int64, account_id Int64, symbol String, side String, "
            "amount Float64, fee Float64, status String, note String, created_at String, "
            "__op LowCardinality(String) DEFAULT 'c', __source_ts_ms Int64 DEFAULT 0, "
            "__deleted LowCardinality(String) DEFAULT 'false') "
            "ENGINE = ReplacingMergeTree(__source_ts_ms) ORDER BY order_id "
            "SETTINGS non_replicated_deduplication_window = 1000;"
        )
    return "\n".join(ddls) + "\n"
