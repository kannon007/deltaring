"""Host hardware metadata capture and Markdown/JSON report rendering."""

from __future__ import annotations

import os
import platform
import time
from typing import Any

from .docker_ops import run_cmd


def _read_linux_cpu_and_ram() -> tuple[str, float]:
    cpu = platform.processor() or platform.machine()
    ram_gib = 0.0
    try:
        with open("/proc/cpuinfo", encoding="utf-8", errors="ignore") as f:
            for line in f:
                if line.lower().startswith("model name"):
                    cpu = line.split(":", 1)[1].strip()
                    break
    except OSError:
        pass
    try:
        with open("/proc/meminfo", encoding="utf-8", errors="ignore") as f:
            for line in f:
                if line.startswith("MemTotal:"):
                    kb = float(line.split()[1])
                    ram_gib = round(kb / (1024.0 * 1024.0), 2)
                    break
    except OSError:
        pass
    return cpu, ram_gib


def collect_host_metadata(deltaring_image: str) -> dict[str, Any]:
    os_name = platform.system()
    cpu = platform.processor() or platform.machine()
    ram_gib = 0.0
    if os_name == "Linux":
        cpu, ram_gib = _read_linux_cpu_and_ram()

    docker_ver = "unknown"
    docker_mem_gib = 0.0
    docker_cpus = 0
    proc = run_cmd(
        ["docker", "info", "--format", "{{.ServerVersion}}|{{.MemTotal}}|{{.NCPU}}"],
        check=False,
    )
    if proc.returncode == 0 and "|" in proc.stdout:
        parts = proc.stdout.strip().split("|")
        docker_ver = parts[0]
        try:
            docker_mem_gib = round(float(parts[1]) / (1024.0**3), 2)
            docker_cpus = int(parts[2])
        except ValueError:
            pass

    git_sha = "unknown"
    gproc = run_cmd(["git", "rev-parse", "--short", "HEAD"], check=False)
    if gproc.returncode == 0:
        git_sha = gproc.stdout.strip()

    return {
        "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "os": f"{os_name} {platform.release()}",
        "arch": platform.machine(),
        "cpu": cpu,
        "logical_cpus": os.cpu_count() or 0,
        "host_ram_gib": ram_gib,
        "docker_version": docker_ver,
        "docker_cpus": docker_cpus,
        "docker_mem_gib": docker_mem_gib,
        "deltaring_image": deltaring_image,
        "git_sha": git_sha,
    }


def _fmt_num(val: Any, suffix: str = "") -> str:
    if val is None:
        return "—"
    if isinstance(val, float):
        return f"{val:,.2f}{suffix}"
    if isinstance(val, int):
        return f"{val:,}{suffix}"
    return f"{val}{suffix}"


def render_markdown_report(meta: dict[str, Any], payload: dict[str, Any]) -> str:
    tracks: list[dict[str, Any]] = payload["tracks"]
    lines = [
        "# DeltaRing End-to-End Benchmark Report",
        "",
        "## 1. Environment & Methodology",
        "",
        f"- **Timestamp (UTC)**: `{meta['timestamp_utc']}`",
        f"- **Git Commit**: `{meta['git_sha']}` · **DeltaRing Image**: `{meta['deltaring_image']}`",
        f"- **Host OS / Arch**: `{meta['os']}` (`{meta['arch']}`)",
        f"- **CPU**: `{meta['cpu']}` ({meta['logical_cpus']} logical CPUs)",
        f"- **Docker Engine**: `{meta['docker_version']}` (`{meta['docker_cpus']}` CPUs, `{meta['docker_mem_gib']} GiB` available)",
        f"- **Preset**: `{payload['preset']}` (`snapshot_rows = {payload['snapshot_rows']:,}`, `cdc_events = {payload['cdc_events']:,}`, `cdc_chunk = {payload['cdc_chunk']:,}`)",
        f"- **Command**: `{payload['command']}`",
        "",
        "Each track runs sequentially in complete isolation with fresh ephemeral PostgreSQL 16 + destination containers and volumes (removed immediately after each track). Peak & average RSS are sampled externally across all sync-engine containers every 500 ms via `docker stats`.",
        "",
        "## 2. Summary Comparison",
        "",
        "| Track | Sync Containers | Cold Start | Snapshot Throughput | Snapshot Time | CDC Catch-Up Latency | Peak Sync RSS | Avg Sync RSS | Exact Parity |",
        "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
    ]
    for t in tracks:
        res = t.get("resources", {})
        parity = "✅ PASS" if t.get("parity_ok") else "❌ FAIL"
        lines.append(
            f"| **{t['track']}** "
            f"| {t.get('sync_container_count', 1)} "
            f"| {_fmt_num(t.get('cold_start_s'), ' s')} "
            f"| {_fmt_num(t.get('snapshot_rows_per_sec'), ' rows/s')} "
            f"| {_fmt_num(t.get('snapshot_s'), ' s')} "
            f"| {_fmt_num(t.get('cdc_catchup_ms'), ' ms')} "
            f"| **{_fmt_num(res.get('peak_sync_rss_mib'), ' MiB')}** "
            f"| {_fmt_num(res.get('avg_sync_rss_mib'), ' MiB')} "
            f"| {parity} |"
        )

    lines.extend(["", "## 3. Per-Track Details", ""])
    for t in tracks:
        res = t.get("resources", {})
        lines.append(f"### `{t['track']}`")
        lines.append("")
        lines.append(f"- **Sync Engine Containers**: `{', '.join(t.get('sync_containers', []))}`")
        snap_rows_track = t.get("snapshot_rows", payload["snapshot_rows"])
        src_engine = t.get("source_engine", "PG")
        tables_label = f" across `{t['tables_count']}` tables" if t.get("tables_count", 1) > 1 else ""
        lines.append(
            f"- **Source {src_engine} Size**: `{_fmt_num(t.get('pg_table_mib'), ' MiB')}`{tables_label} "
            f"(`{snap_rows_track:,}` snapshot rows, `{t.get('cdc_total_mutations', 0):,}` live CDC mutations)"
        )
        lines.append(
            f"- **Snapshot**: `{_fmt_num(t.get('snapshot_s'), ' s')}` "
            f"(`{_fmt_num(t.get('snapshot_rows_per_sec'), ' rows/s')}`, `{_fmt_num(t.get('snapshot_mib_per_sec'), ' MiB/s')}`)"
        )
        lines.append(
            f"- **Live CDC**: {src_engine} write `{_fmt_num(t.get('cdc_pg_write_s'), ' s')}`, "
            f"tail catch-up after {src_engine} commit `{_fmt_num(t.get('cdc_catchup_ms'), ' ms')}`, "
            f"end-to-end CDC rate `{_fmt_num(t.get('cdc_events_per_sec'), ' events/s')}`"
        )
        lines.append(
            f"- **Sync Memory (RSS)**: peak `{_fmt_num(res.get('peak_sync_rss_mib'), ' MiB')}`, "
            f"avg `{_fmt_num(res.get('avg_sync_rss_mib'), ' MiB')}`, "
            f"peak CPU `{_fmt_num(res.get('peak_sync_cpu_pct'), '%')}`, "
            f"per-container peaks `{res.get('per_container_peak_rss_mib', {})}`"
        )
        if "compact_s" in t:
            lines.append(
                f"- **JVM-Free Iceberg Compaction (`deltaring compact`)**: "
                f"`{_fmt_num(t.get('compact_s'), ' s')}`, exit `{t.get('compact_exit_code')}`"
            )
        if "reconcile_s" in t:
            lines.append(
                f"- **65,536-VNode Reconciliation (`deltaring reconcile`)**: "
                f"`{_fmt_num(t.get('reconcile_s'), ' s')}`, all_matched=`{t.get('reconcile_all_matched')}`"
            )
        lines.append(
            f"- **Oracle Verification**: {src_engine} `(rows={t.get('pg_final_rows')}, sum={t.get('pg_final_sum')})` "
            f"vs Target `(rows={t.get('target_final_rows')}, sum={t.get('target_final_sum')})` -> "
            f"**{'PASS' if t.get('parity_ok') else 'FAIL'}**"
        )
        lines.append("")

    return "\n".join(lines)
