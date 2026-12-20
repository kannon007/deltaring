#!/usr/bin/env python3
"""Reproducible end-to-end benchmark runner for DeltaRing vs Debezium + Kafka + ClickHouse.

Zero third-party Python dependencies (Python 3.9+ stdlib only).
Works on both local dev machines (--preset smoke) and native Linux cloud VMs (--preset prod).
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import os
import pathlib
import sys
import time
from typing import Any

from bench_lib.docker_ops import (
    ResourceSampler,
    assert_container_running,
    ch_query,
    cleanup_resources,
    pg_exec,
    post_connector,
    run_cmd,
    wait_ch_ready,
    wait_http_ok,
    wait_pg_ready,
)
from bench_lib.extra_tracks import (
    run_deltaring_mysql_to_clickhouse,
    run_deltaring_pg_to_iceberg_s3,
)
from bench_lib.multi_tracks import (
    run_baseline_debezium_clickhouse_multi,
    run_deltaring_pg_to_clickhouse_multi,
    run_deltaring_pg_to_iceberg_multi,
)
from bench_lib.report import collect_host_metadata, render_markdown_report
from bench_lib.workload import (
    DEBEZIUM_CLICKHOUSE_DDL,
    PG_ORACLE_SQL,
    PG_TABLE_BYTES_SQL,
    PRESETS,
    SCHEMA_SQL,
    SENTINEL_ORDER_ID,
    build_cdc_workload_sql,
    build_seed_sql,
)

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
BENCH_DIR = REPO_ROOT / "benchmarks"
PG_IMAGE = "postgres:16-alpine"
CH_IMAGE = "clickhouse/clickhouse-server:24-alpine"
SINGLE_TRACKS = ["pg-to-iceberg", "pg-to-clickhouse", "baseline-debezium-clickhouse"]
MULTI_TRACKS = ["pg-to-iceberg-multi", "pg-to-clickhouse-multi", "baseline-debezium-clickhouse-multi"]
EXTRA_TRACKS = ["mysql-to-clickhouse", "pg-to-iceberg-s3"]
ALL_TRACKS = SINGLE_TRACKS + MULTI_TRACKS
VALID_TRACKS = ALL_TRACKS + EXTRA_TRACKS


def parse_pg_oracle(raw: str) -> tuple[int, str]:
    line = raw.strip().splitlines()[-1]
    cnt_s, sum_s = line.split("|", 1)
    return int(cnt_s.strip()), f"{float(sum_s.strip()):.2f}"


def start_postgres(name: str, network: str, volume: str, shared_buffers: str) -> None:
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
            "postgres",
            "--label",
            "deltaring.bench=true",
            "-e",
            "POSTGRES_HOST_AUTH_METHOD=trust",
            "-v",
            f"{volume}:/var/lib/postgresql/data",
            PG_IMAGE,
            "postgres",
            "-c",
            "wal_level=logical",
            "-c",
            "max_replication_slots=8",
            "-c",
            "max_wal_senders=8",
            "-c",
            f"shared_buffers={shared_buffers}",
            "-c",
            "max_wal_size=4GB",
            "-c",
            "checkpoint_completion_target=0.9",
        ]
    )
    wait_pg_ready(name)


def start_clickhouse(name: str, network: str, volume: str) -> None:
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
            "clickhouse",
            "--label",
            "deltaring.bench=true",
            "-e",
            "CLICKHOUSE_DB=analytics",
            "-e",
            "CLICKHOUSE_USER=default",
            "-e",
            "CLICKHOUSE_PASSWORD=",
            "-e",
            "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1",
            "-v",
            f"{volume}:/var/lib/clickhouse",
            CH_IMAGE,
        ]
    )
    wait_ch_ready(name)


def read_deltaring_status(container: str) -> dict[str, Any] | None:
    proc = run_cmd(
        ["docker", "exec", container, "deltaring", "status", "/etc/deltaring/job.yaml", "--json"],
        check=False,
        timeout=10.0,
    )
    if proc.returncode != 0 or not proc.stdout.strip():
        return None
    try:
        data = json.loads(proc.stdout)
    except json.JSONDecodeError:
        return None
    if isinstance(data, dict) and "live_status" in data:
        live = data["live_status"]
        return live if isinstance(live, dict) else None
    return data if isinstance(data, dict) else None


def wait_deltaring_streaming(container: str, snapshot_rows: int, timeout_s: float = 1800.0) -> tuple[float, dict[str, Any]]:
    t0 = time.monotonic()
    deadline = t0 + timeout_s
    while time.monotonic() < deadline:
        assert_container_running(container)
        st = read_deltaring_status(container)
        if st:
            ledger = st.get("iron_ledger", {})
            committed = int(ledger.get("sink_committed_rows", 0))
            if st.get("state") == "streaming" and committed >= snapshot_rows:
                return time.monotonic() - t0, st
            if st.get("state") == "failed":
                raise RuntimeError(f"DeltaRing job failed: {st.get('last_error')}")
        time.sleep(0.25)
    raise TimeoutError(f"DeltaRing did not complete snapshot within {timeout_s}s")


def run_deltaring_pg_to_iceberg(
    *,
    snapshot_rows: int,
    cdc_events: int,
    cdc_chunk: int,
    shared_buffers: str,
    deltaring_image: str,
) -> dict[str, Any]:
    run_id = int(time.time())
    net = f"dr_bench_ice_{run_id}"
    pg_c = f"dr_bench_pg_{run_id}"
    dr_c = f"dr_bench_dr_{run_id}"
    pg_v = f"dr_bench_pg_vol_{run_id}"
    dr_v = f"dr_bench_dr_vol_{run_id}"
    job_yaml = str((BENCH_DIR / "configs" / "pg_to_iceberg.yaml").resolve())

    print(f"\n[pg-to-iceberg] Starting isolated Postgres 16 + DeltaRing ({snapshot_rows:,} snapshot + {cdc_events:,} CDC)...", flush=True)
    run_cmd(["docker", "network", "create", net])
    sampler = ResourceSampler([dr_c], interval_s=0.5)
    try:
        start_postgres(pg_c, net, pg_v, shared_buffers)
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

        # Measure cold start until first status.json appears
        cold_start_s = 0.0
        while time.monotonic() - t_boot < 60.0:
            assert_container_running(dr_c)
            if read_deltaring_status(dr_c) is not None:
                cold_start_s = round(time.monotonic() - t_boot, 3)
                break
            time.sleep(0.1)

        snap_s, st_after_snap = wait_deltaring_streaming(dr_c, snapshot_rows)
        print(f"  Snapshot done: {snap_s:.2f}s ({snapshot_rows / snap_s:,.0f} rows/s)", flush=True)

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
                f"FROM pg_replication_slots WHERE slot_name = 'deltaring_bench_iceberg_slot';",
            )
            if flushed.strip().endswith("t"):
                st = read_deltaring_status(dr_c)
                if st:
                    last_st = st
                break
            time.sleep(0.15)
        else:
            raise TimeoutError(f"DeltaRing Iceberg CDC did not flush LSN {target_lsn} (last status: {last_st})")

        t_cdc_done = time.monotonic()
        cdc_pg_write_s = round(t_pg_done - t_cdc_start, 3)
        cdc_catchup_ms = round((t_cdc_done - t_pg_done) * 1000.0, 1)
        cdc_total_s = max(t_cdc_done - t_cdc_start, 0.001)
        print(f"  Live CDC done: pg_write={cdc_pg_write_s:.2f}s, catchup={cdc_catchup_ms:.1f}ms (LSN {target_lsn} flushed)", flush=True)

        # Phase C: JVM-free Iceberg compaction
        t_cmp = time.monotonic()
        cmp_proc = run_cmd(
            [
                "docker",
                "exec",
                dr_c,
                "deltaring",
                "compact",
                "/etc/deltaring/job.yaml",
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
        pg_rows, pg_sum = parse_pg_oracle(pg_exec(pg_c, PG_ORACLE_SQL))
        ledger = last_st.get("iron_ledger", {})
        lhs = int(ledger.get("source_rows", 0)) + int(ledger.get("synthesized_rows", 0))
        rhs = (
            int(ledger.get("sink_committed_rows", 0))
            + int(ledger.get("filtered_rows", 0))
            + int(ledger.get("aux_dlq_rows", 0))
        )
        ledger_balanced = lhs == rhs and int(ledger.get("aux_dlq_rows", 0)) == 0

        return {
            "track": "deltaring: pg-to-iceberg",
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
            "pg_final_rows": pg_rows,
            "pg_final_sum": pg_sum,
            "target_final_rows": counts["expected_live_rows"],
            "target_final_sum": "ledger_verified",
            "iron_ledger": ledger,
            "parity_ok": ledger_balanced and pg_rows == counts["expected_live_rows"],
            "resources": dataclasses.asdict(resources),
        }
    finally:
        sampler.stop()
        cleanup_resources([dr_c, pg_c], [dr_v, pg_v], net)


def run_deltaring_pg_to_clickhouse(
    *,
    snapshot_rows: int,
    cdc_events: int,
    cdc_chunk: int,
    shared_buffers: str,
    deltaring_image: str,
) -> dict[str, Any]:
    run_id = int(time.time())
    net = f"dr_bench_ch_{run_id}"
    pg_c = f"dr_bench_pg_{run_id}"
    ch_c = f"dr_bench_ch_{run_id}"
    dr_c = f"dr_bench_dr_{run_id}"
    pg_v = f"dr_bench_pg_vol_{run_id}"
    ch_v = f"dr_bench_ch_vol_{run_id}"
    dr_v = f"dr_bench_dr_vol_{run_id}"
    job_yaml = str((BENCH_DIR / "configs" / "pg_to_clickhouse.yaml").resolve())

    print(f"\n[pg-to-clickhouse] Starting isolated Postgres 16 + ClickHouse 24 + DeltaRing ({snapshot_rows:,} snapshot + {cdc_events:,} CDC)...", flush=True)
    run_cmd(["docker", "network", "create", net])
    sampler = ResourceSampler([dr_c], interval_s=0.5)
    try:
        start_postgres(pg_c, net, pg_v, shared_buffers)
        start_clickhouse(ch_c, net, ch_v)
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

        snap_s, _ = wait_deltaring_streaming(dr_c, snapshot_rows)
        print(f"  Snapshot done: {snap_s:.2f}s ({snapshot_rows / snap_s:,.0f} rows/s)", flush=True)

        # Phase B: Live CDC mutations + sentinel verified directly in ClickHouse
        cdc_sql, counts = build_cdc_workload_sql(snapshot_rows, cdc_events, cdc_chunk)
        t_cdc_start = time.monotonic()
        pg_exec(pg_c, cdc_sql)
        t_pg_done = time.monotonic()

        deadline = t_pg_done + 900.0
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
            raise TimeoutError("DeltaRing ClickHouse CDC sentinel did not arrive in time")

        t_cdc_done = time.monotonic()
        cdc_pg_write_s = round(t_pg_done - t_cdc_start, 3)
        cdc_catchup_ms = round((t_cdc_done - t_pg_done) * 1000.0, 1)
        cdc_total_s = max(t_cdc_done - t_cdc_start, 0.001)
        print(f"  Live CDC done: pg_write={cdc_pg_write_s:.2f}s, catchup={cdc_catchup_ms:.1f}ms", flush=True)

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
        pg_rows, pg_sum = parse_pg_oracle(pg_exec(pg_c, PG_ORACLE_SQL))
        ch_out = ch_query(
            ch_c,
            "SELECT count(), round(sum(amount), 2) FROM analytics.bench_orders FINAL FORMAT TabSeparated",
        )
        ch_cnt_s, ch_sum_s = ch_out.split("\t", 1)
        ch_rows = int(ch_cnt_s.strip())
        ch_sum = f"{float(ch_sum_s.strip()):.2f}"
        parity_ok = (ch_rows == pg_rows) and (abs(float(ch_sum) - float(pg_sum)) < 0.05)

        return {
            "track": "deltaring: pg-to-clickhouse",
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
            "reconcile_s": reconcile_s,
            "reconcile_all_matched": reconcile_ok,
            "pg_final_rows": pg_rows,
            "pg_final_sum": pg_sum,
            "target_final_rows": ch_rows,
            "target_final_sum": ch_sum,
            "parity_ok": parity_ok,
            "resources": dataclasses.asdict(resources),
        }
    finally:
        sampler.stop()
        cleanup_resources([dr_c, ch_c, pg_c], [dr_v, ch_v, pg_v], net)


def run_baseline_debezium_clickhouse(
    *,
    snapshot_rows: int,
    cdc_events: int,
    cdc_chunk: int,
    shared_buffers: str,
    kafka_heap: str,
    connect_heap: str,
) -> dict[str, Any]:
    base_dir = BENCH_DIR / "baselines" / "debezium-clickhouse"
    compose_file = str((base_dir / "docker-compose.yml").resolve())
    project = f"dr_base_dbz_{int(time.time())}"
    env = os.environ.copy()
    env.update(
        {
            "KAFKA_HEAP_OPTS": kafka_heap,
            "CONNECT_HEAP_OPTS": connect_heap,
            "PG_SHARED_BUFFERS": shared_buffers,
        }
    )

    print(
        f"\n[baseline-debezium-clickhouse] Building/starting PG 16 + Kafka 3.9 KRaft + Debezium 3.7 + ClickHouse Sink 1.7 "
        f"({snapshot_rows:,} snapshot + {cdc_events:,} CDC)...",
        flush=True,
    )
    run_cmd(["docker", "compose", "-p", project, "-f", compose_file, "build"], env=env, timeout=600.0)

    pg_c = f"{project}-postgres-1"
    ch_c = f"{project}-clickhouse-1"
    kafka_c = f"{project}-kafka-1"
    connect_c = f"{project}-connect-1"
    sampler = ResourceSampler([kafka_c, connect_c], interval_s=0.5)

    try:
        # 1. Start Postgres & ClickHouse first so seeding is excluded from sync cold-start & snapshot timer
        run_cmd(["docker", "compose", "-p", project, "-f", compose_file, "up", "-d", "postgres", "clickhouse"], env=env)
        wait_pg_ready(pg_c)
        wait_ch_ready(ch_c)
        pg_exec(pg_c, SCHEMA_SQL)
        pg_exec(pg_c, build_seed_sql(snapshot_rows))
        pg_table_bytes = int(pg_exec(pg_c, PG_TABLE_BYTES_SQL).splitlines()[-1])
        pg_table_mib = round(pg_table_bytes / (1024.0 * 1024.0), 2)
        ch_query(ch_c, DEBEZIUM_CLICKHOUSE_DDL)

        # 2. Start sync stack (Kafka KRaft + Debezium/ClickHouse Connect) and time cold start
        t_boot = time.monotonic()
        run_cmd(["docker", "compose", "-p", project, "-f", compose_file, "up", "-d", "kafka", "connect"], env=env)
        sampler.start()
        wait_http_ok("http://127.0.0.1:18083/connectors", timeout_s=180.0, watch_containers=[kafka_c, connect_c])
        cold_start_s = round(time.monotonic() - t_boot, 3)

        # 3. Register Debezium Postgres Source + ClickHouse Sink connectors and time full snapshot
        t_snap = time.monotonic()
        post_connector("http://127.0.0.1:18083", base_dir / "ch-sink-connector.json")
        post_connector("http://127.0.0.1:18083", base_dir / "pg-source-connector.json")

        deadline = t_snap + 3600.0
        while time.monotonic() < deadline:
            assert_container_running(kafka_c)
            assert_container_running(connect_c)
            cnt = int(ch_query(ch_c, "SELECT count() FROM analytics.bench_orders FINAL WHERE __deleted = 'false'") or "0")
            if cnt >= snapshot_rows:
                break
            time.sleep(0.5)
        else:
            raise TimeoutError("Debezium + ClickHouse baseline snapshot timed out")

        snap_s = time.monotonic() - t_snap
        print(f"  Baseline snapshot done: {snap_s:.2f}s ({snapshot_rows / snap_s:,.0f} rows/s)", flush=True)

        # 4. Phase B: Identical live CDC mutations + sentinel
        cdc_sql, counts = build_cdc_workload_sql(snapshot_rows, cdc_events, cdc_chunk)
        t_cdc_start = time.monotonic()
        pg_exec(pg_c, cdc_sql)
        t_pg_done = time.monotonic()

        deadline = t_pg_done + 1800.0
        while time.monotonic() < deadline:
            assert_container_running(kafka_c)
            assert_container_running(connect_c)
            res = ch_query(
                ch_c,
                f"SELECT count() FROM analytics.bench_orders FINAL WHERE order_id = {SENTINEL_ORDER_ID} AND __deleted = 'false'",
            )
            if res.strip() == "1":
                break
            time.sleep(0.25)
        else:
            raise TimeoutError("Debezium + ClickHouse baseline CDC sentinel timed out")

        t_cdc_done = time.monotonic()
        cdc_pg_write_s = round(t_pg_done - t_cdc_start, 3)
        cdc_catchup_ms = round((t_cdc_done - t_pg_done) * 1000.0, 1)
        cdc_total_s = max(t_cdc_done - t_cdc_start, 0.001)
        print(f"  Baseline live CDC done: pg_write={cdc_pg_write_s:.2f}s, catchup={cdc_catchup_ms:.1f}ms", flush=True)

        resources = sampler.stop()
        pg_rows, pg_sum = parse_pg_oracle(pg_exec(pg_c, PG_ORACLE_SQL))
        ch_out = ch_query(
            ch_c,
            "SELECT count(), round(sum(amount), 2) FROM analytics.bench_orders FINAL WHERE __deleted = 'false' FORMAT TabSeparated",
        )
        ch_cnt_s, ch_sum_s = ch_out.split("\t", 1)
        ch_rows = int(ch_cnt_s.strip())
        ch_sum = f"{float(ch_sum_s.strip()):.2f}"
        parity_ok = (ch_rows == pg_rows) and (abs(float(ch_sum) - float(pg_sum)) < 0.05)

        return {
            "track": "baseline: debezium+kafka+clickhouse",
            "sync_containers": [kafka_c, connect_c],
            "sync_container_count": 2,
            "cold_start_s": cold_start_s,
            "pg_table_mib": pg_table_mib,
            "snapshot_s": round(snap_s, 3),
            "snapshot_rows_per_sec": round(snapshot_rows / max(snap_s, 0.001), 1),
            "snapshot_mib_per_sec": round(pg_table_mib / max(snap_s, 0.001), 2),
            "cdc_total_mutations": counts["total_mutations"],
            "cdc_pg_write_s": cdc_pg_write_s,
            "cdc_catchup_ms": cdc_catchup_ms,
            "cdc_events_per_sec": round(counts["total_mutations"] / cdc_total_s, 1),
            "pg_final_rows": pg_rows,
            "pg_final_sum": pg_sum,
            "target_final_rows": ch_rows,
            "target_final_sum": ch_sum,
            "parity_ok": parity_ok,
            "resources": dataclasses.asdict(resources),
        }
    finally:
        sampler.stop()
        run_cmd(["docker", "compose", "-p", project, "-f", compose_file, "down", "-v", "--remove-orphans"], check=False, env=env)


def main() -> int:
    parser = argparse.ArgumentParser(description="DeltaRing reproducible end-to-end CDC benchmark suite")
    parser.add_argument("--preset", choices=sorted(PRESETS.keys()), default="smoke", help="Workload size preset")
    parser.add_argument(
        "--tracks",
        default="pg-to-iceberg,pg-to-clickhouse",
        help="Comma-separated tracks or group alias: 'all' (6 core PG/Debezium tracks), 'single', 'multi', 'extra' "
        "(pg-to-iceberg,pg-to-clickhouse,baseline-debezium-clickhouse,"
        "pg-to-iceberg-multi,pg-to-clickhouse-multi,baseline-debezium-clickhouse-multi,"
        "mysql-to-clickhouse,pg-to-iceberg-s3)",
    )
    parser.add_argument("--multi-tables", type=int, default=32, help="Number of tables for *-multi tracks (default: 32)")
    parser.add_argument("--rows", type=int, default=None, help="Override snapshot row count")
    parser.add_argument("--cdc-events", type=int, default=None, help="Override live CDC mutation count")
    parser.add_argument("--cdc-chunk", type=int, default=None, help="Override CDC rows per SQL transaction")
    parser.add_argument("--deltaring-image", default="ghcr.io/kannon007/deltaring:latest", help="DeltaRing container image")
    args = parser.parse_args()

    preset = PRESETS[args.preset]
    snapshot_rows = args.rows if args.rows is not None else preset.snapshot_rows
    cdc_events = args.cdc_events if args.cdc_events is not None else preset.cdc_events
    cdc_chunk = args.cdc_chunk if args.cdc_chunk is not None else preset.cdc_chunk

    raw_tracks = args.tracks.strip()
    if raw_tracks == "all":
        selected = list(ALL_TRACKS)
    elif raw_tracks == "single":
        selected = list(SINGLE_TRACKS)
    elif raw_tracks == "multi":
        selected = list(MULTI_TRACKS)
    elif raw_tracks == "extra":
        selected = list(EXTRA_TRACKS)
    else:
        selected = [t.strip() for t in raw_tracks.split(",") if t.strip()]
    for t in selected:
        if t not in VALID_TRACKS:
            parser.error(f"unknown track '{t}' (valid: {', '.join(VALID_TRACKS)}, or all/single/multi/extra)")

    meta = collect_host_metadata(args.deltaring_image)
    results: list[dict[str, Any]] = []

    for track in selected:
        if track == "pg-to-iceberg":
            results.append(
                run_deltaring_pg_to_iceberg(
                    snapshot_rows=snapshot_rows,
                    cdc_events=cdc_events,
                    cdc_chunk=cdc_chunk,
                    shared_buffers=preset.pg_shared_buffers,
                    deltaring_image=args.deltaring_image,
                )
            )
        elif track == "pg-to-clickhouse":
            results.append(
                run_deltaring_pg_to_clickhouse(
                    snapshot_rows=snapshot_rows,
                    cdc_events=cdc_events,
                    cdc_chunk=cdc_chunk,
                    shared_buffers=preset.pg_shared_buffers,
                    deltaring_image=args.deltaring_image,
                )
            )
        elif track == "baseline-debezium-clickhouse":
            results.append(
                run_baseline_debezium_clickhouse(
                    snapshot_rows=snapshot_rows,
                    cdc_events=cdc_events,
                    cdc_chunk=cdc_chunk,
                    shared_buffers=preset.pg_shared_buffers,
                    kafka_heap=preset.kafka_heap,
                    connect_heap=preset.connect_heap,
                )
            )
        elif track == "pg-to-iceberg-multi":
            results.append(
                run_deltaring_pg_to_iceberg_multi(
                    bench_dir=BENCH_DIR,
                    n_tables=args.multi_tables,
                    snapshot_rows=snapshot_rows,
                    cdc_events=cdc_events,
                    cdc_chunk=cdc_chunk,
                    shared_buffers=preset.pg_shared_buffers,
                    deltaring_image=args.deltaring_image,
                    start_postgres=start_postgres,
                    read_deltaring_status=read_deltaring_status,
                    wait_deltaring_streaming=wait_deltaring_streaming,
                    parse_pg_oracle=parse_pg_oracle,
                )
            )
        elif track == "pg-to-clickhouse-multi":
            results.append(
                run_deltaring_pg_to_clickhouse_multi(
                    bench_dir=BENCH_DIR,
                    n_tables=args.multi_tables,
                    snapshot_rows=snapshot_rows,
                    cdc_events=cdc_events,
                    cdc_chunk=cdc_chunk,
                    shared_buffers=preset.pg_shared_buffers,
                    deltaring_image=args.deltaring_image,
                    start_postgres=start_postgres,
                    start_clickhouse=start_clickhouse,
                    read_deltaring_status=read_deltaring_status,
                    wait_deltaring_streaming=wait_deltaring_streaming,
                    parse_pg_oracle=parse_pg_oracle,
                )
            )
        elif track == "baseline-debezium-clickhouse-multi":
            results.append(
                run_baseline_debezium_clickhouse_multi(
                    bench_dir=BENCH_DIR,
                    n_tables=args.multi_tables,
                    snapshot_rows=snapshot_rows,
                    cdc_events=cdc_events,
                    cdc_chunk=cdc_chunk,
                    shared_buffers=preset.pg_shared_buffers,
                    kafka_heap=preset.kafka_heap,
                    connect_heap=preset.connect_heap,
                    parse_pg_oracle=parse_pg_oracle,
                )
            )
        elif track == "mysql-to-clickhouse":
            results.append(
                run_deltaring_mysql_to_clickhouse(
                    bench_dir=BENCH_DIR,
                    snapshot_rows=snapshot_rows,
                    cdc_events=cdc_events,
                    cdc_chunk=cdc_chunk,
                    shared_buffers=preset.pg_shared_buffers,
                    deltaring_image=args.deltaring_image,
                    start_clickhouse=start_clickhouse,
                    read_deltaring_status=read_deltaring_status,
                    wait_deltaring_streaming=wait_deltaring_streaming,
                    parse_oracle=parse_pg_oracle,
                )
            )
        elif track == "pg-to-iceberg-s3":
            results.append(
                run_deltaring_pg_to_iceberg_s3(
                    bench_dir=BENCH_DIR,
                    snapshot_rows=snapshot_rows,
                    cdc_events=cdc_events,
                    cdc_chunk=cdc_chunk,
                    shared_buffers=preset.pg_shared_buffers,
                    deltaring_image=args.deltaring_image,
                    start_postgres=start_postgres,
                    read_deltaring_status=read_deltaring_status,
                    wait_deltaring_streaming=wait_deltaring_streaming,
                    parse_oracle=parse_pg_oracle,
                )
            )

    payload = {
        "preset": args.preset,
        "snapshot_rows": snapshot_rows,
        "cdc_events": cdc_events,
        "cdc_chunk": cdc_chunk,
        "command": "python3 benchmarks/run_bench.py " + " ".join(sys.argv[1:]),
        "host": meta,
        "tracks": results,
    }
    out_dir = BENCH_DIR / "results" / f"{time.strftime('%Y%m%d_%H%M%S', time.gmtime())}_{args.preset}"
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "results.json").write_text(json.dumps(payload, indent=2), encoding="utf-8")
    md = render_markdown_report(meta, payload)
    (out_dir / "REPORT.md").write_text(md, encoding="utf-8")

    print("\n" + "=" * 72)
    print(md)
    print("=" * 72)
    print(f"Saved JSON + Markdown report to: {out_dir}")
    return 0 if all(r.get("parity_ok") for r in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
