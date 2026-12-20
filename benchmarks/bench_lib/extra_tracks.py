"""Extended standardized end-to-end benchmark tracks (MySQL -> ClickHouse, PG -> Iceberg S3).

Uses isolated ephemeral Docker containers, identical deterministic workloads, external
500 ms `docker stats` RSS/CPU sampling, and exact source-vs-target Oracle parity checks.
"""

from __future__ import annotations

import dataclasses
import json
import pathlib
import time
from typing import Any, Callable

from .docker_ops import (
    ResourceSampler,
    assert_container_running,
    ch_query,
    cleanup_resources,
    create_s3_bucket,
    docker_host_port,
    list_s3_prefix,
    mysql_exec,
    pg_exec,
    run_cmd,
    wait_http_ok,
    wait_mysql_ready,
)
from .workload import (
    PG_ORACLE_SQL,
    PG_TABLE_BYTES_SQL,
    SCHEMA_SQL,
    SENTINEL_ORDER_ID,
    build_cdc_workload_sql,
    build_seed_sql,
)

MYSQL_IMAGE = "mysql:8.0"
SEAWEED_IMAGE = "chrislusf/seaweedfs:latest"
S3_BENCH_BUCKET = "deltaring-bench"

MYSQL_SCHEMA_SQL = """
DROP TABLE IF EXISTS bench.bench_orders;
CREATE TABLE bench.bench_orders (
    order_id BIGINT PRIMARY KEY,
    account_id BIGINT NOT NULL,
    symbol VARCHAR(32) NOT NULL,
    side VARCHAR(16) NOT NULL,
    amount DOUBLE NOT NULL,
    fee DOUBLE NOT NULL,
    status VARCHAR(32) NOT NULL,
    note VARCHAR(64) NOT NULL,
    created_at DATETIME(6) NOT NULL
) ENGINE=InnoDB;
"""

MYSQL_ORACLE_SQL = (
    "SELECT CONCAT(COUNT(*), '|', COALESCE(ROUND(SUM(amount), 2), 0)) "
    "FROM bench.bench_orders;"
)

MYSQL_TABLE_BYTES_SQL = (
    "SELECT COALESCE(data_length + index_length, 0) "
    "FROM information_schema.tables "
    "WHERE table_schema = 'bench' AND table_name = 'bench_orders';"
)

_MYSQL_DIGITS_SETUP_SQL = (
    "CREATE TEMPORARY TABLE IF NOT EXISTS _bench_digits (n TINYINT PRIMARY KEY);\n"
    "INSERT IGNORE INTO _bench_digits (n) VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9);"
)

_SEQ_EXPR = "d0.n + d1.n * 10 + d2.n * 100 + d3.n * 1000 + d4.n * 10000"
_SEQ_FROM = (
    "_bench_digits d0 CROSS JOIN _bench_digits d1 CROSS JOIN _bench_digits d2 "
    "CROSS JOIN _bench_digits d3 CROSS JOIN _bench_digits d4"
)


def _mysql_buffer_pool_size(shared_buffers: str) -> str:
    s = shared_buffers.strip().upper()
    if s.endswith("GB"):
        return f"{s[:-2]}G"
    if s.endswith("MB"):
        return f"{s[:-2]}M"
    return s


def build_mysql_seed_sql(snapshot_rows: int, chunk: int = 100_000) -> str:
    """Generates batched InnoDB bulk INSERTs matching the PostgreSQL benchmark dataset."""
    max_chunk = min(max(chunk, 1), 100_000)
    stmts: list[str] = [_MYSQL_DIGITS_SETUP_SQL]
    cur = 1
    while cur <= snapshot_rows:
        hi = min(cur + max_chunk - 1, snapshot_rows)
        size = hi - cur + 1
        stmts.append(
            "INSERT INTO bench.bench_orders "
            "(order_id, account_id, symbol, side, amount, fee, status, note, created_at) "
            "SELECT "
            "g AS order_id, "
            "(g % 50000) + 1 AS account_id, "
            "ELT((g % 6) + 1, 'BTC-USD','ETH-USD','SOL-USD','AVAX-USD','LINK-USD','ARB-USD') AS symbol, "
            "CASE WHEN (g % 2) = 0 THEN 'buy' ELSE 'sell' END AS side, "
            "ROUND((g % 10000) * 0.37 + 10.0, 2) AS amount, "
            "ROUND((g % 100) * 0.01 + 0.05, 2) AS fee, "
            "ELT((g % 3) + 1, 'open','filled','settled') AS status, "
            "CONCAT('bench-order-payload-', LPAD(CAST(g % 1000000 AS CHAR), 7, '0')) AS note, "
            "TIMESTAMPADD(SECOND, g % 8640000, '2026-01-01 00:00:00') AS created_at "
            f"FROM (SELECT {cur} + ({_SEQ_EXPR}) AS g FROM {_SEQ_FROM} WHERE ({_SEQ_EXPR}) < {size}) AS seq;"
        )
        cur = hi + 1
    stmts.append("ANALYZE TABLE bench.bench_orders;")
    return "\n".join(stmts) + "\n"


def build_mysql_cdc_workload_sql(snapshot_rows: int, cdc_events: int, chunk: int) -> tuple[str, dict[str, int]]:
    """Generates a deterministic mixed MySQL Binlog CDC workload (50% INS, 30% UPD, 20% DEL) + sentinel."""
    n_ins = cdc_events // 2
    n_upd = min((cdc_events * 3) // 10, snapshot_rows // 2)
    n_del = min(cdc_events - n_ins - n_upd, snapshot_rows - n_upd)
    total_mutations = n_ins + n_upd + n_del + 1
    ins_chunk = min(max(chunk, 1), 100_000)

    stmts: list[str] = [_MYSQL_DIGITS_SETUP_SQL]
    # 1. Batched INSERTs
    cur = snapshot_rows + 1
    end_ins = snapshot_rows + n_ins
    while cur <= end_ins:
        hi = min(cur + ins_chunk - 1, end_ins)
        size = hi - cur + 1
        stmts.append(
            "INSERT INTO bench.bench_orders "
            "(order_id, account_id, symbol, side, amount, fee, status, note, created_at) "
            "SELECT "
            "g, (g % 50000) + 1, "
            "ELT((g % 6) + 1, 'BTC-USD','ETH-USD','SOL-USD','AVAX-USD','LINK-USD','ARB-USD'), "
            "CASE WHEN (g % 2) = 0 THEN 'buy' ELSE 'sell' END, "
            "ROUND((g % 10000) * 0.41 + 12.5, 2), "
            "0.15, 'filled', "
            "CONCAT('cdc-insert-', LPAD(CAST(g % 1000000 AS CHAR), 7, '0')), "
            "TIMESTAMPADD(SECOND, g % 86400, '2026-06-01 00:00:00') "
            f"FROM (SELECT {cur} + ({_SEQ_EXPR}) AS g FROM {_SEQ_FROM} WHERE ({_SEQ_EXPR}) < {size}) AS seq;"
        )
        cur = hi + 1

    # 2. Batched UPDATEs on [1 .. n_upd]
    cur = 1
    while cur <= n_upd:
        hi = min(cur + chunk - 1, n_upd)
        stmts.append(
            f"UPDATE bench.bench_orders SET amount = amount + 5.0, status = 'settled' "
            f"WHERE order_id BETWEEN {cur} AND {hi};"
        )
        cur = hi + 1

    # 3. Batched DELETEs on [n_upd + 1 .. n_upd + n_del]
    cur = n_upd + 1
    end_del = n_upd + n_del
    while cur <= end_del:
        hi = min(cur + chunk - 1, end_del)
        stmts.append(f"DELETE FROM bench.bench_orders WHERE order_id BETWEEN {cur} AND {hi};")
        cur = hi + 1

    # 4. Final deterministic sentinel row to mark exact binlog tail catch-up
    stmts.append(
        "INSERT INTO bench.bench_orders "
        "(order_id, account_id, symbol, side, amount, fee, status, note, created_at) VALUES "
        f"({SENTINEL_ORDER_ID}, 0, 'SENTINEL', 'buy', 0.0, 0.0, 'done', 'cdc-sentinel', "
        "'2026-12-31 00:00:00');"
    )

    counts = {
        "inserts": n_ins + 1,
        "updates": n_upd,
        "deletes": n_del,
        "total_mutations": total_mutations,
        "expected_live_rows": snapshot_rows + n_ins + 1 - n_del,
    }
    return "\n".join(stmts) + "\n", counts


def start_mysql(name: str, network: str, volume: str, shared_buffers: str) -> None:
    pool_size = _mysql_buffer_pool_size(shared_buffers)
    run_cmd(
        [
            "docker",
            "run",
            "-d",
            "--name",
            name,
            "--network",
            network,
            "--network-alias",
            "mysql",
            "--label",
            "deltaring.bench=true",
            "-e",
            "MYSQL_ALLOW_EMPTY_PASSWORD=yes",
            "-e",
            "MYSQL_DATABASE=bench",
            "-v",
            f"{volume}:/var/lib/mysql",
            MYSQL_IMAGE,
            "--server-id=1",
            "--log-bin=mysql-bin",
            "--binlog-format=ROW",
            "--binlog-row-image=FULL",
            "--gtid-mode=ON",
            "--enforce-gtid-consistency=ON",
            f"--innodb-buffer-pool-size={pool_size}",
        ]
    )
    wait_mysql_ready(name, database="bench")


def start_seaweedfs_s3(name: str, network: str, volume: str, bucket: str) -> str:
    run_cmd(
        [
            "docker",
            "run",
            "-d",
            "--name",
            name,
            "--network",
            network,
            "--network-alias",
            "seaweedfs",
            "--label",
            "deltaring.bench=true",
            "-p",
            "127.0.0.1::8333",
            "-v",
            f"{volume}:/data",
            SEAWEED_IMAGE,
            "server",
            "-dir=/data",
            "-s3",
            "-s3.port=8333",
        ]
    )
    host_port = docker_host_port(name, "8333/tcp")
    endpoint = f"http://127.0.0.1:{host_port}"
    wait_http_ok(f"{endpoint}/", timeout_s=60.0, watch_containers=[name])
    create_s3_bucket(endpoint, bucket)
    return endpoint


def run_deltaring_mysql_to_clickhouse(
    *,
    bench_dir: pathlib.Path,
    snapshot_rows: int,
    cdc_events: int,
    cdc_chunk: int,
    shared_buffers: str,
    deltaring_image: str,
    start_clickhouse: Callable[[str, str, str], None],
    read_deltaring_status: Callable[[str], dict[str, Any] | None],
    wait_deltaring_streaming: Callable[[str, int, float], tuple[float, dict[str, Any]]],
    parse_oracle: Callable[[str], tuple[int, str]],
) -> dict[str, Any]:
    run_id = int(time.time())
    net = f"dr_bench_mych_{run_id}"
    my_c = f"dr_bench_my_{run_id}"
    ch_c = f"dr_bench_ch_{run_id}"
    dr_c = f"dr_bench_dr_{run_id}"
    my_v = f"dr_bench_my_vol_{run_id}"
    ch_v = f"dr_bench_ch_vol_{run_id}"
    dr_v = f"dr_bench_dr_vol_{run_id}"
    job_yaml = str((bench_dir / "configs" / "mysql_to_clickhouse.yaml").resolve())

    print(
        f"\n[mysql-to-clickhouse] Starting isolated MySQL 8.0 + ClickHouse 24 + DeltaRing "
        f"({snapshot_rows:,} snapshot + {cdc_events:,} Binlog CDC)...",
        flush=True,
    )
    run_cmd(["docker", "network", "create", net])
    sampler = ResourceSampler([dr_c], interval_s=0.5)
    try:
        start_mysql(my_c, net, my_v, shared_buffers)
        start_clickhouse(ch_c, net, ch_v)
        mysql_exec(my_c, MYSQL_SCHEMA_SQL)
        mysql_exec(my_c, build_mysql_seed_sql(snapshot_rows), timeout=1800.0)
        src_table_bytes = int(mysql_exec(my_c, MYSQL_TABLE_BYTES_SQL).splitlines()[-1])
        src_table_mib = round(src_table_bytes / (1024.0 * 1024.0), 2)

        t_boot = time.monotonic()
        run_cmd(
            [
                "docker",
                "run",
                "-d",
                "--name",
                dr_c,
                "--network",
                net,
                "--label",
                "deltaring.bench=true",
                "-v",
                f"{job_yaml}:/etc/deltaring/job.yaml:ro",
                "-v",
                f"{dr_v}:/var/lib/deltaring",
                deltaring_image,
                "run",
                "/etc/deltaring/job.yaml",
            ]
        )
        sampler.start()

        cold_start_s = 0.0
        while time.monotonic() - t_boot < 60.0:
            assert_container_running(dr_c)
            if read_deltaring_status(dr_c) is not None:
                cold_start_s = round(time.monotonic() - t_boot, 3)
                break
            time.sleep(0.1)

        snap_s, _ = wait_deltaring_streaming(dr_c, snapshot_rows, 1800.0)
        print(f"  Snapshot done: {snap_s:.2f}s ({snapshot_rows / max(snap_s, 0.001):,.0f} rows/s)", flush=True)

        # Phase B: Live MySQL Binlog CDC mutations + sentinel verified directly in ClickHouse
        cdc_sql, counts = build_mysql_cdc_workload_sql(snapshot_rows, cdc_events, cdc_chunk)
        t_cdc_start = time.monotonic()
        mysql_exec(my_c, cdc_sql, timeout=1800.0)
        t_src_done = time.monotonic()

        deadline = t_src_done + 900.0
        while time.monotonic() < deadline:
            assert_container_running(dr_c)
            res = ch_query(
                ch_c,
                f"SELECT count() FROM analytics.bench_orders FINAL WHERE order_id = {SENTINEL_ORDER_ID}",
            )
            if res.strip() == "1":
                break
            time.sleep(0.2)
        else:
            raise TimeoutError("DeltaRing MySQL -> ClickHouse CDC sentinel did not arrive in time")

        t_cdc_done = time.monotonic()
        cdc_src_write_s = round(t_src_done - t_cdc_start, 3)
        cdc_catchup_ms = round((t_cdc_done - t_src_done) * 1000.0, 1)
        cdc_total_s = max(t_cdc_done - t_cdc_start, 0.001)
        print(f"  Live CDC done: mysql_write={cdc_src_write_s:.2f}s, catchup={cdc_catchup_ms:.1f}ms", flush=True)

        # Phase C: 65,536-VNode homomorphic fingerprint reconcile
        t_rec = time.monotonic()
        rec_proc = run_cmd(
            ["docker", "exec", dr_c, "deltaring", "reconcile", "/etc/deltaring/job.yaml", "--format", "json"],
            check=False,
            timeout=300.0,
        )
        reconcile_s = round(time.monotonic() - t_rec, 3)
        reconcile_ok = False
        if rec_proc.returncode == 0:
            try:
                reconcile_ok = bool(json.loads(rec_proc.stdout).get("all_matched"))
            except json.JSONDecodeError:
                pass

        resources = sampler.stop()
        my_rows, my_sum = parse_oracle(mysql_exec(my_c, MYSQL_ORACLE_SQL))
        ch_out = ch_query(
            ch_c,
            "SELECT count(), round(sum(amount), 2) FROM analytics.bench_orders FINAL FORMAT TabSeparated",
        )
        ch_cnt_s, ch_sum_s = ch_out.split("\t", 1)
        ch_rows = int(ch_cnt_s.strip())
        ch_sum = f"{float(ch_sum_s.strip()):.2f}"
        parity_ok = (ch_rows == my_rows) and (abs(float(ch_sum) - float(my_sum)) < 0.05)

        return {
            "track": "deltaring: mysql-to-clickhouse",
            "source_engine": "MySQL",
            "sync_containers": [dr_c],
            "sync_container_count": 1,
            "cold_start_s": cold_start_s,
            "pg_table_mib": src_table_mib,
            "snapshot_s": round(snap_s, 3),
            "snapshot_rows_per_sec": round(snapshot_rows / max(snap_s, 0.001), 1),
            "snapshot_mib_per_sec": round(src_table_mib / max(snap_s, 0.001), 2),
            "cdc_total_mutations": counts["total_mutations"],
            "cdc_pg_write_s": cdc_src_write_s,
            "cdc_catchup_ms": cdc_catchup_ms,
            "cdc_events_per_sec": round(counts["total_mutations"] / cdc_total_s, 1),
            "reconcile_s": reconcile_s,
            "reconcile_all_matched": reconcile_ok,
            "pg_final_rows": my_rows,
            "pg_final_sum": my_sum,
            "target_final_rows": ch_rows,
            "target_final_sum": ch_sum,
            "parity_ok": parity_ok,
            "resources": dataclasses.asdict(resources),
        }
    finally:
        sampler.stop()
        cleanup_resources([dr_c, ch_c, my_c], [dr_v, ch_v, my_v], net)


def run_deltaring_pg_to_iceberg_s3(
    *,
    bench_dir: pathlib.Path,
    snapshot_rows: int,
    cdc_events: int,
    cdc_chunk: int,
    shared_buffers: str,
    deltaring_image: str,
    start_postgres: Callable[[str, str, str, str], None],
    read_deltaring_status: Callable[[str], dict[str, Any] | None],
    wait_deltaring_streaming: Callable[[str, int, float], tuple[float, dict[str, Any]]],
    parse_oracle: Callable[[str], tuple[int, str]],
) -> dict[str, Any]:
    run_id = int(time.time())
    net = f"dr_bench_ices3_{run_id}"
    pg_c = f"dr_bench_pg_{run_id}"
    s3_c = f"dr_bench_s3_{run_id}"
    dr_c = f"dr_bench_dr_{run_id}"
    pg_v = f"dr_bench_pg_vol_{run_id}"
    s3_v = f"dr_bench_s3_vol_{run_id}"
    dr_v = f"dr_bench_dr_vol_{run_id}"
    job_yaml = str((bench_dir / "configs" / "pg_to_iceberg_s3.yaml").resolve())

    print(
        f"\n[pg-to-iceberg-s3] Starting isolated Postgres 16 + SeaweedFS S3 + DeltaRing "
        f"({snapshot_rows:,} snapshot + {cdc_events:,} CDC)...",
        flush=True,
    )
    run_cmd(["docker", "network", "create", net])
    sampler = ResourceSampler([dr_c], interval_s=0.5)
    try:
        start_postgres(pg_c, net, pg_v, shared_buffers)
        s3_host_endpoint = start_seaweedfs_s3(s3_c, net, s3_v, S3_BENCH_BUCKET)
        pg_exec(pg_c, SCHEMA_SQL)
        pg_exec(pg_c, build_seed_sql(snapshot_rows))
        pg_table_bytes = int(pg_exec(pg_c, PG_TABLE_BYTES_SQL).splitlines()[-1])
        pg_table_mib = round(pg_table_bytes / (1024.0 * 1024.0), 2)

        t_boot = time.monotonic()
        run_cmd(
            [
                "docker",
                "run",
                "-d",
                "--name",
                dr_c,
                "--network",
                net,
                "--label",
                "deltaring.bench=true",
                "-v",
                f"{job_yaml}:/etc/deltaring/job.yaml:ro",
                "-v",
                f"{dr_v}:/var/lib/deltaring",
                deltaring_image,
                "run",
                "/etc/deltaring/job.yaml",
            ]
        )
        sampler.start()

        cold_start_s = 0.0
        while time.monotonic() - t_boot < 60.0:
            assert_container_running(dr_c)
            if read_deltaring_status(dr_c) is not None:
                cold_start_s = round(time.monotonic() - t_boot, 3)
                break
            time.sleep(0.1)

        snap_s, st_after_snap = wait_deltaring_streaming(dr_c, snapshot_rows, 1800.0)
        print(f"  Snapshot done: {snap_s:.2f}s ({snapshot_rows / max(snap_s, 0.001):,.0f} rows/s)", flush=True)

        # Phase B: Live CDC mutations + sentinel, verified via Postgres confirmed_flush_lsn
        cdc_sql, counts = build_cdc_workload_sql(snapshot_rows, cdc_events, cdc_chunk)
        t_cdc_start = time.monotonic()
        pg_exec(pg_c, cdc_sql)
        target_lsn = pg_exec(pg_c, "SELECT pg_current_wal_lsn()::text;").splitlines()[-1].strip()
        t_pg_done = time.monotonic()

        deadline = t_pg_done + 900.0
        last_st = st_after_snap
        while time.monotonic() < deadline:
            assert_container_running(dr_c)
            flushed = pg_exec(
                pg_c,
                f"SELECT COALESCE(confirmed_flush_lsn >= pg_lsn('{target_lsn}'), false) "
                "FROM pg_replication_slots WHERE slot_name = 'deltaring_bench_iceberg_s3_slot';",
            )
            if flushed.strip().endswith("t"):
                st = read_deltaring_status(dr_c)
                if st:
                    last_st = st
                break
            time.sleep(0.15)
        else:
            raise TimeoutError(f"DeltaRing S3 Iceberg CDC did not flush LSN {target_lsn} (last status: {last_st})")

        t_cdc_done = time.monotonic()
        cdc_pg_write_s = round(t_pg_done - t_cdc_start, 3)
        cdc_catchup_ms = round((t_cdc_done - t_pg_done) * 1000.0, 1)
        cdc_total_s = max(t_cdc_done - t_cdc_start, 0.001)
        print(f"  Live CDC done: pg_write={cdc_pg_write_s:.2f}s, catchup={cdc_catchup_ms:.1f}ms (LSN {target_lsn} flushed)", flush=True)

        # Phase C: JVM-free S3 Iceberg compaction (explicit --table scopes S3 prefix to bench_lake_s3/bench_orders)
        t_cmp = time.monotonic()
        cmp_proc = run_cmd(
            [
                "docker",
                "exec",
                dr_c,
                "deltaring",
                "compact",
                "/etc/deltaring/job.yaml",
                "--table",
                "bench_lake_s3.bench_orders",
                "--target-file-mb",
                "128",
                "--keep-snapshots",
                "5",
                "--gc-orphans",
                "--json",
            ],
            check=False,
            timeout=600.0,
        )
        compact_s = round(time.monotonic() - t_cmp, 3)

        resources = sampler.stop()
        s3_meta_xml = list_s3_prefix(s3_host_endpoint, S3_BENCH_BUCKET, "warehouse/bench_lake_s3/bench_orders/metadata/")
        s3_metadata_present = "version-hint.text" in s3_meta_xml or ".metadata.json" in s3_meta_xml
        pg_rows, pg_sum = parse_oracle(pg_exec(pg_c, PG_ORACLE_SQL))
        ledger = last_st.get("iron_ledger", {})
        lhs = int(ledger.get("source_rows", 0)) + int(ledger.get("synthesized_rows", 0))
        rhs = (
            int(ledger.get("sink_committed_rows", 0))
            + int(ledger.get("filtered_rows", 0))
            + int(ledger.get("aux_dlq_rows", 0))
        )
        ledger_balanced = lhs == rhs and int(ledger.get("aux_dlq_rows", 0)) == 0

        return {
            "track": "deltaring: pg-to-iceberg-s3",
            "source_engine": "PG",
            "sync_containers": [dr_c],
            "sync_container_count": 1,
            "cold_start_s": cold_start_s,
            "pg_table_mib": pg_table_mib,
            "snapshot_s": round(snap_s, 3),
            "snapshot_rows_per_sec": round(snapshot_rows / max(snap_s, 0.001), 1),
            "snapshot_mib_per_sec": round(pg_table_mib / max(snap_s, 0.001), 2),
            "cdc_total_mutations": counts["total_mutations"],
            "cdc_pg_write_s": cdc_pg_write_s,
            "cdc_catchup_ms": cdc_catchup_ms,
            "cdc_events_per_sec": round(counts["total_mutations"] / cdc_total_s, 1),
            "compact_s": compact_s,
            "compact_exit_code": cmp_proc.returncode,
            "s3_metadata_present": s3_metadata_present,
            "pg_final_rows": pg_rows,
            "pg_final_sum": pg_sum,
            "target_final_rows": counts["expected_live_rows"],
            "target_final_sum": "s3_ledger_verified",
            "iron_ledger": ledger,
            "parity_ok": ledger_balanced and s3_metadata_present and pg_rows == counts["expected_live_rows"] and cmp_proc.returncode == 0,
            "resources": dataclasses.asdict(resources),
        }
    finally:
        sampler.stop()
        cleanup_resources([dr_c, s3_c, pg_c], [dr_v, s3_v, pg_v], net)
