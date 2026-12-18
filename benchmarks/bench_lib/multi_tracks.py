"""Multi-table (N=32 default) end-to-end benchmark tracks for DeltaRing vs Debezium + Kafka + ClickHouse.

Showcases DeltaRing S1 table-level parallel prepare + atomic Group-Commit multiplexing N tables
over a single PostgreSQL replication connection against a fair multi-task Kafka Connect baseline.
"""

from __future__ import annotations

import dataclasses
import json
import os
import pathlib
import time
import urllib.error
import urllib.request
from typing import Any, Callable

from .docker_ops import (
    ResourceSampler,
    assert_container_running,
    ch_exec_script,
    ch_query,
    cleanup_resources,
    pg_exec,
    run_cmd,
    wait_ch_ready,
    wait_http_ok,
    wait_pg_ready,
)
from .workload import (
    SENTINEL_ORDER_ID,
    build_multi_cdc_workload_sql,
    build_multi_debezium_ch_ddl,
    build_multi_pg_oracle_sql,
    build_multi_pg_table_bytes_sql,
    build_multi_schema_sql,
    build_multi_seed_sql,
    multi_table_names,
)


def _post_connector_json(connect_url: str, payload: dict[str, Any]) -> None:
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        f"{connect_url}/connectors",
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30.0) as resp:
            if resp.status not in (200, 201):
                raise RuntimeError(f"POST connector '{payload.get('name')}' failed: HTTP {resp.status}")
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"POST connector '{payload.get('name')}' failed: HTTP {exc.code}: {body}") from exc


def _ch_multi_count_sql(n_tables: int, where_clause: str = "") -> str:
    w = f" WHERE {where_clause}" if where_clause else ""
    unions = " UNION ALL ".join(
        f"SELECT count() AS c FROM analytics.{t} FINAL{w}" for t in multi_table_names(n_tables)
    )
    return f"SELECT sum(c) FROM ({unions})"


def _ch_multi_oracle_sql(n_tables: int, where_clause: str = "") -> str:
    w = f" WHERE {where_clause}" if where_clause else ""
    unions = " UNION ALL ".join(
        f"SELECT count() AS c, sum(amount) AS s FROM analytics.{t} FINAL{w}"
        for t in multi_table_names(n_tables)
    )
    return f"SELECT sum(c), round(sum(s), 2) FROM ({unions}) FORMAT TabSeparated"


def run_deltaring_pg_to_iceberg_multi(
    *,
    bench_dir: pathlib.Path,
    n_tables: int,
    snapshot_rows: int,
    cdc_events: int,
    cdc_chunk: int,
    shared_buffers: str,
    deltaring_image: str,
    start_postgres: Callable[[str, str, str, str], None],
    read_deltaring_status: Callable[[str], dict[str, Any] | None],
    wait_deltaring_streaming: Callable[[str, int, float], tuple[float, dict[str, Any]]],
    parse_pg_oracle: Callable[[str], tuple[int, str]],
) -> dict[str, Any]:
    run_id = int(time.time())
    net = f"dr_bench_icem_{run_id}"
    pg_c = f"dr_bench_pg_{run_id}"
    dr_c = f"dr_bench_dr_{run_id}"
    pg_v = f"dr_bench_pg_vol_{run_id}"
    dr_v = f"dr_bench_dr_vol_{run_id}"
    job_yaml = str((bench_dir / "configs" / "pg_to_iceberg_multi.yaml").resolve())

    seed_sql, actual_snap, per_table = build_multi_seed_sql(n_tables, snapshot_rows)
    print(
        f"\n[pg-to-iceberg-multi] Starting isolated Postgres 16 ({n_tables} tables) + DeltaRing "
        f"({actual_snap:,} snapshot + ~{cdc_events:,} interleaved CDC)...",
        flush=True,
    )
    run_cmd(["docker", "network", "create", net])
    sampler = ResourceSampler([dr_c], interval_s=0.5)
    try:
        start_postgres(pg_c, net, pg_v, shared_buffers)
        pg_exec(pg_c, build_multi_schema_sql(n_tables))
        pg_exec(pg_c, seed_sql, timeout=900.0)
        pg_table_bytes = int(pg_exec(pg_c, build_multi_pg_table_bytes_sql(n_tables)).splitlines()[-1])
        pg_table_mib = round(pg_table_bytes / (1024.0 * 1024.0), 2)

        t_boot = time.monotonic()
        run_cmd(
            [
                "docker", "run", "-d", "--name", dr_c, "--network", net,
                "--label", "deltaring.bench=true",
                "-v", f"{job_yaml}:/etc/deltaring/job.yaml:ro",
                "-v", f"{dr_v}:/var/lib/deltaring",
                deltaring_image, "run", "/etc/deltaring/job.yaml",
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

        snap_s, st_after_snap = wait_deltaring_streaming(dr_c, actual_snap, 1800.0)
        print(f"  Snapshot ({n_tables} tables) done: {snap_s:.2f}s ({actual_snap / snap_s:,.0f} rows/s)", flush=True)

        cdc_sql, counts = build_multi_cdc_workload_sql(n_tables, per_table, cdc_events, cdc_chunk)
        t_cdc_start = time.monotonic()
        pg_exec(pg_c, cdc_sql, timeout=900.0)
        target_lsn = pg_exec(pg_c, "SELECT pg_current_wal_lsn()::text;").splitlines()[-1].strip()
        t_pg_done = time.monotonic()

        deadline = t_pg_done + 900.0
        last_st = st_after_snap
        while time.monotonic() < deadline:
            assert_container_running(dr_c)
            flushed = pg_exec(
                pg_c,
                f"SELECT COALESCE(confirmed_flush_lsn >= pg_lsn('{target_lsn}'), false) "
                "FROM pg_replication_slots WHERE slot_name = 'deltaring_bench_iceberg_multi_slot';",
            )
            if flushed.strip().endswith("t"):
                st = read_deltaring_status(dr_c)
                if st:
                    last_st = st
                break
            time.sleep(0.15)
        else:
            raise TimeoutError(f"DeltaRing multi-table Iceberg CDC did not flush LSN {target_lsn}")

        t_cdc_done = time.monotonic()
        cdc_pg_write_s = round(t_pg_done - t_cdc_start, 3)
        cdc_catchup_ms = round((t_cdc_done - t_pg_done) * 1000.0, 1)
        cdc_total_s = max(t_cdc_done - t_cdc_start, 0.001)
        print(f"  Live CDC ({n_tables} tables) done: pg_write={cdc_pg_write_s:.2f}s, catchup={cdc_catchup_ms:.1f}ms", flush=True)

        t_cmp = time.monotonic()
        cmp_proc = run_cmd(
            [
                "docker", "exec", dr_c, "deltaring", "compact", "/etc/deltaring/job.yaml",
                "--target-file-mb", "128", "--keep-snapshots", "5", "--gc-orphans", "--json",
            ],
            check=False,
            timeout=600.0,
        )
        compact_s = round(time.monotonic() - t_cmp, 3)

        resources = sampler.stop()
        pg_rows, pg_sum = parse_pg_oracle(pg_exec(pg_c, build_multi_pg_oracle_sql(n_tables)))
        ledger = last_st.get("iron_ledger", {})
        lhs = int(ledger.get("source_rows", 0)) + int(ledger.get("synthesized_rows", 0))
        rhs = (
            int(ledger.get("sink_committed_rows", 0))
            + int(ledger.get("filtered_rows", 0))
            + int(ledger.get("aux_dlq_rows", 0))
        )
        ledger_balanced = lhs == rhs and int(ledger.get("aux_dlq_rows", 0)) == 0

        return {
            "track": f"deltaring: pg-to-iceberg ({n_tables} tables)",
            "tables_count": n_tables,
            "snapshot_rows": actual_snap,
            "sync_containers": [dr_c],
            "sync_container_count": 1,
            "cold_start_s": cold_start_s,
            "pg_table_mib": pg_table_mib,
            "snapshot_s": round(snap_s, 3),
            "snapshot_rows_per_sec": round(actual_snap / max(snap_s, 0.001), 1),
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


def run_deltaring_pg_to_clickhouse_multi(
    *,
    bench_dir: pathlib.Path,
    n_tables: int,
    snapshot_rows: int,
    cdc_events: int,
    cdc_chunk: int,
    shared_buffers: str,
    deltaring_image: str,
    start_postgres: Callable[[str, str, str, str], None],
    start_clickhouse: Callable[[str, str, str], None],
    read_deltaring_status: Callable[[str], dict[str, Any] | None],
    wait_deltaring_streaming: Callable[[str, int, float], tuple[float, dict[str, Any]]],
    parse_pg_oracle: Callable[[str], tuple[int, str]],
) -> dict[str, Any]:
    run_id = int(time.time())
    net = f"dr_bench_chm_{run_id}"
    pg_c = f"dr_bench_pg_{run_id}"
    ch_c = f"dr_bench_ch_{run_id}"
    dr_c = f"dr_bench_dr_{run_id}"
    pg_v = f"dr_bench_pg_vol_{run_id}"
    ch_v = f"dr_bench_ch_vol_{run_id}"
    dr_v = f"dr_bench_dr_vol_{run_id}"
    job_yaml = str((bench_dir / "configs" / "pg_to_clickhouse_multi.yaml").resolve())

    seed_sql, actual_snap, per_table = build_multi_seed_sql(n_tables, snapshot_rows)
    print(
        f"\n[pg-to-clickhouse-multi] Starting isolated Postgres 16 ({n_tables} tables) + ClickHouse 24 + DeltaRing "
        f"({actual_snap:,} snapshot + ~{cdc_events:,} interleaved CDC)...",
        flush=True,
    )
    run_cmd(["docker", "network", "create", net])
    sampler = ResourceSampler([dr_c], interval_s=0.5)
    try:
        start_postgres(pg_c, net, pg_v, shared_buffers)
        start_clickhouse(ch_c, net, ch_v)
        pg_exec(pg_c, build_multi_schema_sql(n_tables))
        pg_exec(pg_c, seed_sql, timeout=900.0)
        pg_table_bytes = int(pg_exec(pg_c, build_multi_pg_table_bytes_sql(n_tables)).splitlines()[-1])
        pg_table_mib = round(pg_table_bytes / (1024.0 * 1024.0), 2)

        t_boot = time.monotonic()
        run_cmd(
            [
                "docker", "run", "-d", "--name", dr_c, "--network", net,
                "--label", "deltaring.bench=true",
                "-v", f"{job_yaml}:/etc/deltaring/job.yaml:ro",
                "-v", f"{dr_v}:/var/lib/deltaring",
                deltaring_image, "run", "/etc/deltaring/job.yaml",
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

        snap_s, _ = wait_deltaring_streaming(dr_c, actual_snap, 1800.0)
        print(f"  Snapshot ({n_tables} tables) done: {snap_s:.2f}s ({actual_snap / snap_s:,.0f} rows/s)", flush=True)

        cdc_sql, counts = build_multi_cdc_workload_sql(n_tables, per_table, cdc_events, cdc_chunk)
        t_cdc_start = time.monotonic()
        pg_exec(pg_c, cdc_sql, timeout=900.0)
        t_pg_done = time.monotonic()

        sentinel_sql = _ch_multi_count_sql(n_tables, f"order_id = {SENTINEL_ORDER_ID}")
        deadline = t_pg_done + 900.0
        while time.monotonic() < deadline:
            assert_container_running(dr_c)
            if int(ch_query(ch_c, sentinel_sql) or "0") == n_tables:
                break
            time.sleep(0.2)
        else:
            raise TimeoutError(f"DeltaRing multi-table ClickHouse CDC sentinels ({n_tables} tables) timed out")

        t_cdc_done = time.monotonic()
        cdc_pg_write_s = round(t_pg_done - t_cdc_start, 3)
        cdc_catchup_ms = round((t_cdc_done - t_pg_done) * 1000.0, 1)
        cdc_total_s = max(t_cdc_done - t_cdc_start, 0.001)
        print(f"  Live CDC ({n_tables} tables) done: pg_write={cdc_pg_write_s:.2f}s, catchup={cdc_catchup_ms:.1f}ms", flush=True)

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
        pg_rows, pg_sum = parse_pg_oracle(pg_exec(pg_c, build_multi_pg_oracle_sql(n_tables)))
        ch_out = ch_query(ch_c, _ch_multi_oracle_sql(n_tables))
        ch_cnt_s, ch_sum_s = ch_out.split("\t", 1)
        ch_rows = int(ch_cnt_s.strip())
        ch_sum = f"{float(ch_sum_s.strip()):.2f}"
        parity_ok = (ch_rows == pg_rows) and (abs(float(ch_sum) - float(pg_sum)) < 0.1)

        return {
            "track": f"deltaring: pg-to-clickhouse ({n_tables} tables)",
            "tables_count": n_tables,
            "snapshot_rows": actual_snap,
            "sync_containers": [dr_c],
            "sync_container_count": 1,
            "cold_start_s": cold_start_s,
            "pg_table_mib": pg_table_mib,
            "snapshot_s": round(snap_s, 3),
            "snapshot_rows_per_sec": round(actual_snap / max(snap_s, 0.001), 1),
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


def run_baseline_debezium_clickhouse_multi(
    *,
    bench_dir: pathlib.Path,
    n_tables: int,
    snapshot_rows: int,
    cdc_events: int,
    cdc_chunk: int,
    shared_buffers: str,
    kafka_heap: str,
    connect_heap: str,
    parse_pg_oracle: Callable[[str], tuple[int, str]],
) -> dict[str, Any]:
    base_dir = bench_dir / "baselines" / "debezium-clickhouse"
    compose_file = str((base_dir / "docker-compose.yml").resolve())
    project = f"dr_base_dbzm_{int(time.time())}"
    env = os.environ.copy()
    env.update(
        {
            "KAFKA_HEAP_OPTS": kafka_heap,
            "CONNECT_HEAP_OPTS": connect_heap,
            "PG_SHARED_BUFFERS": shared_buffers,
        }
    )

    seed_sql, actual_snap, per_table = build_multi_seed_sql(n_tables, snapshot_rows)
    names = multi_table_names(n_tables)
    print(
        f"\n[baseline-debezium-clickhouse-multi] Starting PG 16 ({n_tables} tables) + Kafka 3.9 + Debezium 3.7 "
        f"+ ClickHouse Sink 1.7 (tasks.max=4, {actual_snap:,} snapshot + ~{cdc_events:,} interleaved CDC)...",
        flush=True,
    )
    run_cmd(["docker", "compose", "-p", project, "-f", compose_file, "build"], env=env, timeout=600.0)

    pg_c = f"{project}-postgres-1"
    ch_c = f"{project}-clickhouse-1"
    kafka_c = f"{project}-kafka-1"
    connect_c = f"{project}-connect-1"
    sampler = ResourceSampler([kafka_c, connect_c], interval_s=0.5)

    try:
        run_cmd(["docker", "compose", "-p", project, "-f", compose_file, "up", "-d", "postgres", "clickhouse"], env=env)
        wait_pg_ready(pg_c)
        wait_ch_ready(ch_c)
        pg_exec(pg_c, build_multi_schema_sql(n_tables))
        pg_exec(pg_c, seed_sql, timeout=900.0)
        pg_table_bytes = int(pg_exec(pg_c, build_multi_pg_table_bytes_sql(n_tables)).splitlines()[-1])
        pg_table_mib = round(pg_table_bytes / (1024.0 * 1024.0), 2)
        ch_exec_script(ch_c, build_multi_debezium_ch_ddl(n_tables))

        run_cmd(["docker", "compose", "-p", project, "-f", compose_file, "up", "-d", "kafka", "connect"], env=env)
        sampler.start()
        cold_start_s = round(
            wait_http_ok("http://127.0.0.1:18083/connectors", timeout_s=180.0, watch_containers=[kafka_c, connect_c]),
            3,
        )

        pg_src_cfg = json.loads((base_dir / "pg-source-connector.json").read_text(encoding="utf-8"))
        pg_src_cfg["config"]["table.include.list"] = ",".join(f"public.{t}" for t in names)
        pg_src_cfg["config"]["slot.name"] = "debezium_bench_ch_multi_slot"

        ch_sink_cfg = json.loads((base_dir / "ch-sink-connector.json").read_text(encoding="utf-8"))
        ch_sink_cfg["config"]["tasks.max"] = "4"
        ch_sink_cfg["config"]["topics"] = ",".join(f"pgbench.public.{t}" for t in names)
        ch_sink_cfg["config"]["topic2TableMap"] = ",".join(f"pgbench.public.{t}={t}" for t in names)

        t_snap = time.monotonic()
        _post_connector_json("http://127.0.0.1:18083", ch_sink_cfg)
        _post_connector_json("http://127.0.0.1:18083", pg_src_cfg)

        snap_count_sql = _ch_multi_count_sql(n_tables, "__deleted = 'false'")
        deadline = t_snap + 3600.0
        while time.monotonic() < deadline:
            assert_container_running(kafka_c)
            assert_container_running(connect_c)
            if int(ch_query(ch_c, snap_count_sql) or "0") >= actual_snap:
                break
            time.sleep(0.5)
        else:
            raise TimeoutError(f"Debezium + ClickHouse multi-table ({n_tables}) snapshot timed out")

        snap_s = time.monotonic() - t_snap
        print(f"  Baseline snapshot ({n_tables} tables) done: {snap_s:.2f}s ({actual_snap / snap_s:,.0f} rows/s)", flush=True)

        cdc_sql, counts = build_multi_cdc_workload_sql(n_tables, per_table, cdc_events, cdc_chunk)
        t_cdc_start = time.monotonic()
        pg_exec(pg_c, cdc_sql, timeout=900.0)
        t_pg_done = time.monotonic()

        sentinel_sql = _ch_multi_count_sql(n_tables, f"order_id = {SENTINEL_ORDER_ID} AND __deleted = 'false'")
        deadline = t_pg_done + 1800.0
        while time.monotonic() < deadline:
            assert_container_running(kafka_c)
            assert_container_running(connect_c)
            if int(ch_query(ch_c, sentinel_sql) or "0") == n_tables:
                break
            time.sleep(0.25)
        else:
            raise TimeoutError(f"Debezium + ClickHouse multi-table ({n_tables}) CDC sentinels timed out")

        t_cdc_done = time.monotonic()
        cdc_pg_write_s = round(t_pg_done - t_cdc_start, 3)
        cdc_catchup_ms = round((t_cdc_done - t_pg_done) * 1000.0, 1)
        cdc_total_s = max(t_cdc_done - t_cdc_start, 0.001)
        print(f"  Baseline live CDC ({n_tables} tables) done: pg_write={cdc_pg_write_s:.2f}s, catchup={cdc_catchup_ms:.1f}ms", flush=True)

        resources = sampler.stop()
        pg_rows, pg_sum = parse_pg_oracle(pg_exec(pg_c, build_multi_pg_oracle_sql(n_tables)))
        ch_out = ch_query(ch_c, _ch_multi_oracle_sql(n_tables, "__deleted = 'false'"))
        ch_cnt_s, ch_sum_s = ch_out.split("\t", 1)
        ch_rows = int(ch_cnt_s.strip())
        ch_sum = f"{float(ch_sum_s.strip()):.2f}"
        parity_ok = (ch_rows == pg_rows) and (abs(float(ch_sum) - float(pg_sum)) < 0.1)

        return {
            "track": f"baseline: debezium+kafka+clickhouse ({n_tables} tables)",
            "tables_count": n_tables,
            "snapshot_rows": actual_snap,
            "sync_containers": [kafka_c, connect_c],
            "sync_container_count": 2,
            "cold_start_s": cold_start_s,
            "pg_table_mib": pg_table_mib,
            "snapshot_s": round(snap_s, 3),
            "snapshot_rows_per_sec": round(actual_snap / max(snap_s, 0.001), 1),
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
