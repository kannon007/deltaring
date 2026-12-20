"""Docker lifecycle helpers, SQL runners, and background container RSS/CPU sampler."""

from __future__ import annotations

import json
import pathlib
import re
import subprocess
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import Any


def run_cmd(
    cmd: list[str],
    *,
    check: bool = True,
    input_text: str | None = None,
    env: dict[str, str] | None = None,
    cwd: str | None = None,
    timeout: float | None = None,
) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(
        cmd,
        input=input_text,
        text=True,
        capture_output=True,
        check=False,
        env=env,
        cwd=cwd,
        timeout=timeout,
    )
    if check and proc.returncode != 0:
        tail = "\n".join(((proc.stderr or "") + "\n" + (proc.stdout or "")).strip().splitlines()[-40:])
        raise RuntimeError(f"Command {cmd!r} failed (exit={proc.returncode}):\n{tail}")
    return proc


_MEM_RE = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*([KMGTP]?i?B)\s*$", re.IGNORECASE)
_UNIT_MIB = {
    "b": 1.0 / (1024.0 * 1024.0),
    "kb": 1000.0 / (1024.0 * 1024.0),
    "kib": 1.0 / 1024.0,
    "mb": 1000.0 * 1000.0 / (1024.0 * 1024.0),
    "mib": 1.0,
    "gb": (1000.0**3) / (1024.0 * 1024.0),
    "gib": 1024.0,
    "tb": (1000.0**4) / (1024.0 * 1024.0),
    "tib": 1024.0 * 1024.0,
}


def parse_docker_mem_mib(raw: str) -> float:
    """Parses the usage portion of `docker stats` MemUsage (e.g. '42.3MiB / 31.3GiB')."""
    used = raw.split("/", 1)[0].strip()
    m = _MEM_RE.match(used)
    if not m:
        return 0.0
    val = float(m.group(1))
    unit = m.group(2).lower()
    return val * _UNIT_MIB.get(unit, 0.0)


def parse_cpu_pct(raw: str) -> float:
    s = raw.strip().rstrip("%").strip()
    try:
        return float(s)
    except ValueError:
        return 0.0


@dataclass
class ResourceSummary:
    peak_sync_rss_mib: float = 0.0
    avg_sync_rss_mib: float = 0.0
    peak_sync_cpu_pct: float = 0.0
    per_container_peak_rss_mib: dict[str, float] = field(default_factory=dict)
    samples: int = 0


class ResourceSampler:
    """Samples container RSS (MiB) and CPU% every `interval_s` using `docker stats --no-stream`."""

    def __init__(self, sync_containers: list[str], interval_s: float = 0.5) -> None:
        self.sync_containers = list(sync_containers)
        self.interval_s = interval_s
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._sync_rss_series: list[float] = []
        self._peak_cpu = 0.0
        self._per_peak: dict[str, float] = {c: 0.0 for c in sync_containers}

    def start(self) -> None:
        self._stop.clear()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def stop(self) -> ResourceSummary:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5.0)
        samples = len(self._sync_rss_series)
        peak_rss = max(self._sync_rss_series, default=0.0)
        avg_rss = (sum(self._sync_rss_series) / samples) if samples else 0.0
        return ResourceSummary(
            peak_sync_rss_mib=round(peak_rss, 2),
            avg_sync_rss_mib=round(avg_rss, 2),
            peak_sync_cpu_pct=round(self._peak_cpu, 1),
            per_container_peak_rss_mib={k: round(v, 2) for k, v in self._per_peak.items()},
            samples=samples,
        )

    def _loop(self) -> None:
        while not self._stop.is_set():
            self._sample_once()
            self._stop.wait(self.interval_s)

    def _sample_once(self) -> None:
        if not self.sync_containers:
            return
        cmd = [
            "docker",
            "stats",
            "--no-stream",
            "--format",
            "{{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}",
            *self.sync_containers,
        ]
        try:
            proc = run_cmd(cmd, check=False, timeout=5.0)
        except Exception:
            return
        if proc.returncode != 0:
            return
        total_rss = 0.0
        total_cpu = 0.0
        seen = 0
        for line in proc.stdout.splitlines():
            parts = line.split("\t")
            if len(parts) < 3:
                continue
            name, mem_raw, cpu_raw = parts[0].strip(), parts[1], parts[2]
            rss = parse_docker_mem_mib(mem_raw)
            cpu = parse_cpu_pct(cpu_raw)
            total_rss += rss
            total_cpu += cpu
            seen += 1
            if name in self._per_peak:
                self._per_peak[name] = max(self._per_peak[name], rss)
            else:
                self._per_peak[name] = rss
        if seen > 0:
            self._sync_rss_series.append(total_rss)
            self._peak_cpu = max(self._peak_cpu, total_cpu)


def pg_exec(container: str, sql: str, timeout: float = 600.0) -> str:
    proc = run_cmd(
        [
            "docker",
            "exec",
            "-i",
            container,
            "psql",
            "-U",
            "postgres",
            "-d",
            "postgres",
            "-v",
            "ON_ERROR_STOP=1",
            "-At",
            "-F",
            "|",
        ],
        input_text=sql,
        timeout=timeout,
    )
    return proc.stdout.strip()


def wait_pg_ready(container: str, timeout_s: float = 60.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        proc = run_cmd(
            ["docker", "exec", container, "pg_isready", "-U", "postgres", "-d", "postgres"],
            check=False,
            timeout=5.0,
        )
        if proc.returncode == 0:
            return
        time.sleep(0.5)
    raise TimeoutError(f"PostgreSQL container '{container}' did not become ready within {timeout_s}s")


def mysql_exec(container: str, sql: str, database: str = "bench", timeout: float = 900.0) -> str:
    proc = run_cmd(
        [
            "docker",
            "exec",
            "-i",
            container,
            "mysql",
            "-h",
            "127.0.0.1",
            "-P",
            "3306",
            "-uroot",
            "-D",
            database,
            "--batch",
            "--raw",
            "--skip-column-names",
        ],
        input_text=sql,
        timeout=timeout,
    )
    return proc.stdout.strip()


def wait_mysql_ready(container: str, database: str = "bench", timeout_s: float = 90.0) -> None:
    deadline = time.monotonic() + timeout_s
    consecutive_ok = 0
    while time.monotonic() < deadline:
        assert_container_running(container)
        proc = run_cmd(
            [
                "docker",
                "exec",
                container,
                "mysql",
                "-h",
                "127.0.0.1",
                "-P",
                "3306",
                "-uroot",
                "-D",
                database,
                "-e",
                "SELECT 1",
            ],
            check=False,
            timeout=5.0,
        )
        if proc.returncode == 0:
            consecutive_ok += 1
            if consecutive_ok >= 2:
                return
            time.sleep(1.0)
            continue
        consecutive_ok = 0
        time.sleep(0.5)
    raise TimeoutError(f"MySQL container '{container}' did not become ready within {timeout_s}s")


def docker_host_port(container: str, container_port: str) -> int:
    proc = run_cmd(["docker", "port", container, container_port], timeout=10.0)
    first_line = proc.stdout.strip().splitlines()[0].strip()
    return int(first_line.rsplit(":", 1)[-1])


def create_s3_bucket(endpoint_url: str, bucket: str, timeout_s: float = 30.0) -> None:
    url = f"{endpoint_url.rstrip('/')}/{bucket}"
    req = urllib.request.Request(url, data=b"", headers={"Content-Length": "0"}, method="PUT")
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            if resp.status not in (200, 201, 204):
                raise RuntimeError(f"PUT bucket '{bucket}' failed: HTTP {resp.status}")
    except urllib.error.HTTPError as exc:
        if exc.code == 409:
            return
        body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"PUT bucket '{bucket}' failed: HTTP {exc.code}: {body}") from exc


def list_s3_prefix(endpoint_url: str, bucket: str, prefix: str, timeout_s: float = 30.0) -> str:
    url = f"{endpoint_url.rstrip('/')}/{bucket}?list-type=2&prefix={prefix}"
    with urllib.request.urlopen(url, timeout=timeout_s) as resp:
        return resp.read().decode("utf-8", errors="replace")


def ch_query(container: str, sql: str, database: str = "analytics", timeout: float = 120.0) -> str:
    proc = run_cmd(
        ["docker", "exec", container, "clickhouse-client", "--database", database, "--query", sql],
        timeout=timeout,
    )
    return proc.stdout.strip()


def ch_exec_script(container: str, sql: str, database: str = "analytics", timeout: float = 120.0) -> str:
    proc = run_cmd(
        ["docker", "exec", "-i", container, "clickhouse-client", "--database", database, "--multiquery"],
        input_text=sql,
        timeout=timeout,
    )
    return proc.stdout.strip()


def wait_ch_ready(container: str, timeout_s: float = 60.0) -> None:
    deadline = time.monotonic() + timeout_s
    consecutive_ok = 0
    while time.monotonic() < deadline:
        proc = run_cmd(
            ["docker", "exec", container, "clickhouse-client", "--database", "analytics", "--query", "SELECT 1"],
            check=False,
            timeout=5.0,
        )
        if proc.returncode == 0:
            consecutive_ok += 1
            if consecutive_ok >= 2:
                return
            time.sleep(1.0)
            continue
        consecutive_ok = 0
        time.sleep(0.5)
    raise TimeoutError(f"ClickHouse container '{container}' did not become ready within {timeout_s}s")


def post_connector(connect_url: str, payload: pathlib.Path | dict[str, Any]) -> None:
    if isinstance(payload, pathlib.Path):
        data = payload.read_bytes()
        label = payload.name
    else:
        data = json.dumps(payload).encode("utf-8")
        label = f"connector '{payload.get('name')}'"
    req = urllib.request.Request(
        f"{connect_url}/connectors",
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30.0) as resp:
            if resp.status not in (200, 201):
                raise RuntimeError(f"POST {label} failed: HTTP {resp.status}")
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"POST {label} failed: HTTP {exc.code}: {body}") from exc


def wait_http_ok(
    url: str,
    timeout_s: float = 120.0,
    watch_containers: list[str] | None = None,
) -> float:
    t0 = time.monotonic()
    deadline = t0 + timeout_s
    while time.monotonic() < deadline:
        for c in watch_containers or ():
            assert_container_running(c)
        try:
            with urllib.request.urlopen(url, timeout=3.0) as resp:
                if 200 <= resp.status < 300:
                    return time.monotonic() - t0
        except (urllib.error.URLError, TimeoutError, OSError):
            pass
        time.sleep(0.5)
    raise TimeoutError(f"HTTP endpoint '{url}' did not return 2xx within {timeout_s}s")


def assert_container_running(container: str) -> None:
    proc = run_cmd(
        ["docker", "inspect", "-f", "{{.State.Running}} {{.State.ExitCode}}", container],
        check=False,
        timeout=5.0,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"Container '{container}' disappeared: {proc.stderr.strip()}")
    parts = proc.stdout.strip().split()
    if not parts or parts[0].lower() != "true":
        code = parts[1] if len(parts) > 1 else "?"
        logs = run_cmd(["docker", "logs", "--tail", "50", container], check=False, timeout=10.0)
        tail = (logs.stdout + "\n" + logs.stderr).strip()
        raise RuntimeError(f"Container '{container}' exited unexpectedly (code={code}):\n{tail}")


def cleanup_resources(
    containers: list[str],
    volumes: list[str],
    network: str | None = None,
) -> None:
    for c in containers:
        run_cmd(["docker", "rm", "-f", "-v", c], check=False)
    for v in volumes:
        run_cmd(["docker", "volume", "rm", "-f", v], check=False)
    if network:
        run_cmd(["docker", "network", "rm", network], check=False)
