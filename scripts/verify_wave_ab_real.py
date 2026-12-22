#!/usr/bin/env python3
"""Ephemeral real-container E2E verification suite for DeltaRing Wave A/B connectors.

Runs one lightweight container at a time (`--rm --tmpfs --label deltaring.ephemeral=true`,
guaranteed `try/finally` removal) and exercises the REAL `deltaring` CLI binary (`doctor` + `run`).
Zero third-party Python dependencies (stdlib only).
"""

from __future__ import annotations

import argparse
import base64
import json
import pathlib
import secrets
import socket
import struct
import subprocess
import sys
import tempfile
import time
import urllib.request
import urllib.error


REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
DEFAULT_BIN = REPO_ROOT / "target" / "release-max" / ("deltaring.exe" if sys.platform == "win32" else "deltaring")


def run_cmd(args: list[str], *, check: bool = True, timeout: float = 120.0, input_text: str | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(args, check=check, capture_output=True, text=True, timeout=timeout, input=input_text)


def host_port(cid: str, container_port: str) -> int:
    out = run_cmd(["docker", "port", cid, container_port]).stdout.strip()
    return int(out.splitlines()[0].rsplit(":", 1)[1])


def start_ephemeral(image: str, *, env: dict[str, str] | None = None, ports: list[str] | None = None,
                    tmpfs: list[str] | None = None, extra_args: list[str] | None = None,
                    cmd: list[str] | None = None) -> str:
    args = ["docker", "run", "-d", "--rm", "--label", "deltaring.ephemeral=true"]
    for k, v in (env or {}).items():
        args += ["-e", f"{k}={v}"]
    for p in (ports or []):
        args += ["-p", f"127.0.0.1::{p}"]
    for t in (tmpfs or []):
        args += ["--tmpfs", t]
    args += (extra_args or [])
    args.append(image)
    args += (cmd or [])
    return run_cmd(args, timeout=600.0).stdout.strip()


def stop_ephemeral(cid: str | None) -> None:
    if cid:
        subprocess.run(["docker", "rm", "-f", "-v", cid], capture_output=True, timeout=30.0)


def wait_tcp(host: str, port: int, timeout_s: float = 60.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1.0):
                return
        except OSError:
            time.sleep(0.25)
    raise RuntimeError(f"TCP {host}:{port} not ready after {timeout_s}s")


def http_json(method: str, url: str, body: dict | list | None = None, headers: dict[str, str] | None = None,
              timeout: float = 15.0) -> tuple[int, str]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    hdrs = {"Content-Type": "application/json", **(headers or {})}
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", errors="replace")


def wait_http(url: str, timeout_s: float = 90.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            st, _ = http_json("GET", url, timeout=3.0)
            if 200 <= st < 400:
                return
        except Exception:
            pass
        time.sleep(0.5)
    raise RuntimeError(f"HTTP {url} not ready after {timeout_s}s")


def run_doctor_and_job(dr_bin: pathlib.Path, yaml_path: pathlib.Path, *, expect_run: bool = True,
                       timeout: float = 60.0) -> tuple[dict, dict | None]:
    doc = run_cmd([str(dr_bin), "doctor", str(yaml_path), "--json"], check=False, timeout=timeout)
    if doc.returncode != 0:
        raise RuntimeError(f"doctor failed ({doc.returncode}):\nSTDOUT: {doc.stdout}\nSTDERR: {doc.stderr}")
    doc_json = json.loads(doc.stdout)
    summary = None
    if expect_run:
        run = run_cmd([str(dr_bin), "run", str(yaml_path)], check=False, timeout=timeout)
        if run.returncode != 0:
            raise RuntimeError(f"run failed ({run.returncode}):\nSTDOUT: {run.stdout}\nSTDERR: {run.stderr}")
        summary = json.loads(run.stdout.strip().splitlines()[-1])
        assert summary.get("ledger_balanced") is True, f"unbalanced ledger: {summary}"
    return doc_json, summary


def posix(p: pathlib.Path) -> str:
    return p.as_posix()


def read_jsonl_rows(base: pathlib.Path) -> list[dict]:
    rows = []
    for f in sorted(base.rglob("*.jsonl")):
        for line in f.read_text(encoding="utf-8").splitlines():
            if line.strip():
                rows.append(json.loads(line))
    return rows


# ---------------------------------------------------------------------------
# 1. Redis 7.4 (cached locally): hash sink + TTL + scan_hash source + stream_cdc source
# ---------------------------------------------------------------------------
def test_redis(dr_bin: pathlib.Path) -> str:
    cid = None
    try:
        pw = secrets.token_hex(12)
        cid = start_ephemeral(
            "redis:7.4-alpine",
            ports=["6379"],
            tmpfs=["/data:rw,size=64m"],
            cmd=["redis-server", "--requirepass", pw, "--save", "", "--appendonly", "no"],
        )
        port = host_port(cid, "6379/tcp")
        wait_tcp("127.0.0.1", port, 30.0)
        with tempfile.TemporaryDirectory() as td:
            d = pathlib.Path(td)
            src_dir = d / "src" / "default" / "profiles"
            src_dir.mkdir(parents=True)
            (src_dir / "seed.jsonl").write_text(
                '{"user_id":1,"name":"alice","score":10.5}\n'
                '{"user_id":2,"name":"bob","score":20.0}\n'
                '{"user_id":3,"name":"carol","score":30.25}\n',
                encoding="utf-8",
            )
            env_pw = pw
            # A: files (jsonl) -> redis (hash + TTL)
            y_sink = d / "to_redis.yaml"
            y_sink.write_text(f"""version: 1
name: wave_b_to_redis
read_mode: full_snapshot
write_mode: upsert
source:
  kind: files
  path: "{posix(d / 'src')}"
  format: jsonl
  namespace: default
  table: profiles
  pk_columns: [user_id]
  schema:
    - {{ name: user_id, data_type: i64, nullable: false }}
    - {{ name: name, data_type: string, nullable: false }}
    - {{ name: score, data_type: f64, nullable: false }}
tables:
  include: ["default.profiles"]
sink:
  kind: redis
  host: 127.0.0.1
  port: {port}
  password: "{env_pw}"
  db: 0
  data_type: hash
  key_template: "profile:{{user_id}}"
  ttl_seconds: 3600
state:
  checkpoint_dir: "{posix(d / 'ckpt_sink')}"
""", encoding="utf-8")
            _, s_sink = run_doctor_and_job(dr_bin, y_sink)
            assert s_sink["sink_committed_rows"] == 3, s_sink
            hget = run_cmd(["docker", "exec", cid, "redis-cli", "-a", pw, "--no-auth-warning", "HGETALL", "profile:2"]).stdout.strip().splitlines()
            kv = dict(zip(hget[0::2], hget[1::2]))
            assert kv.get("name") == "bob" and float(kv.get("score", "0")) == 20.0, kv
            ttl = int(run_cmd(["docker", "exec", cid, "redis-cli", "-a", pw, "--no-auth-warning", "TTL", "profile:2"]).stdout.strip())
            assert 100 < ttl <= 3600, ttl

            # B: redis (scan_hash) -> files (jsonl)
            out_scan = d / "out_scan"
            y_src = d / "from_redis_scan.yaml"
            y_src.write_text(f"""version: 1
name: wave_b_from_redis_scan
read_mode: full_snapshot
write_mode: append
source:
  kind: redis
  host: 127.0.0.1
  port: {port}
  password: "{env_pw}"
  db: 0
  mode: scan_hash
  key_pattern: "profile:*"
  namespace: redis
  table: profiles
tables:
  include: ["redis.profiles"]
sink:
  kind: files
  path: "{posix(out_scan)}"
  format: jsonl
state:
  checkpoint_dir: "{posix(d / 'ckpt_scan')}"
""", encoding="utf-8")
            _, s_src = run_doctor_and_job(dr_bin, y_src)
            assert s_src["sink_committed_rows"] == 3, s_src
            scanned = read_jsonl_rows(out_scan)
            assert sorted(r["name"] for r in scanned) == ["alice", "bob", "carol"], scanned

            # C: redis stream (XADD + _op) -> files (jsonl) via cdc_only (live XREAD!)
            run_cmd(["docker", "exec", cid, "redis-cli", "-a", pw, "--no-auth-warning", "XADD", "orders_s", "*", "order_id", "101", "amt", "42.5", "_op", "+1"])
            run_cmd(["docker", "exec", cid, "redis-cli", "-a", pw, "--no-auth-warning", "XADD", "orders_s", "*", "order_id", "102", "amt", "99.0", "_op", "+1"])
            out_st = d / "out_stream"
            ckpt_st = d / "ckpt_st"
            y_st = d / "from_redis_stream.yaml"
            y_st.write_text(f"""version: 1
name: wave_b_from_redis_stream
read_mode: cdc_only
write_mode: append
source:
  kind: redis
  host: 127.0.0.1
  port: {port}
  password: "{env_pw}"
  db: 0
  mode: stream_cdc
  streams: ["orders_s"]
  namespace: redis
  table: orders_s
tables:
  include: ["redis.orders_s"]
sink:
  kind: files
  path: "{posix(out_st)}"
  format: jsonl
state:
  checkpoint_dir: "{posix(ckpt_st)}"
  poll_interval_ms: 50
  checkpoint_interval_ms: 100
""", encoding="utf-8")
            run_doctor_and_job(dr_bin, y_st, expect_run=False)
            p_st = subprocess.Popen([str(dr_bin), "run", str(y_st)], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            sp_st = ckpt_st / "status.json"
            deadline = time.monotonic() + 15.0
            s_st = {}
            while time.monotonic() < deadline:
                if sp_st.exists():
                    try:
                        s_st = json.loads(sp_st.read_text(encoding="utf-8"))
                        if s_st["iron_ledger"]["sink_committed_rows"] >= 2:
                            break
                    except Exception:
                        pass
                if p_st.poll() is not None:
                    raise RuntimeError(f"redis stream_cdc exited early: {p_st.communicate()}")
                time.sleep(0.05)
            (ckpt_st / "stop.trigger").write_bytes(b"")
            out_s, err_s = p_st.communicate(timeout=15)
            assert p_st.returncode == 0, f"redis stream_cdc stop failed: {err_s}"
            assert s_st.get("iron_ledger", {}).get("sink_committed_rows") == 2, s_st
        return "PASS (doctor + hash sink TTL + scan_hash round-trip + stream_cdc XREAD)"
    finally:
        stop_ephemeral(cid)


# ---------------------------------------------------------------------------
# 2. NATS JetStream (nats:2-alpine -js): sink Nats-Msg-Id + source durable pull + ACK
# ---------------------------------------------------------------------------
def nats_js_req(port: int, subject: str, payload: dict, token: str) -> dict:
    with socket.create_connection(("127.0.0.1", port), timeout=10.0) as s:
        f = s.makefile("rwb")
        _info = f.readline()
        connect = json.dumps({"verbose": False, "pedantic": False, "auth_token": token, "lang": "python"}).encode()
        f.write(b"CONNECT " + connect + b"\r\n")
        inbox = f"_INBOX.{secrets.token_hex(6)}"
        f.write(f"SUB {inbox} 1\r\n".encode())
        body = json.dumps(payload).encode()
        f.write(f"PUB {subject} {inbox} {len(body)}\r\n".encode() + body + b"\r\n")
        f.flush()
        while True:
            line = f.readline()
            if not line:
                raise RuntimeError("NATS closed before reply")
            if line.startswith(b"PING"):
                f.write(b"PONG\r\n")
                f.flush()
                continue
            if line.startswith(b"MSG "):
                n = int(line.decode().strip().split()[-1])
                raw = f.read(n)
                f.read(2)
                return json.loads(raw.decode())


def test_nats(dr_bin: pathlib.Path) -> str:
    cid = None
    try:
        tok = secrets.token_hex(12)
        cid = start_ephemeral(
            "nats:2-alpine",
            ports=["4222"],
            tmpfs=["/data:rw,size=64m"],
            cmd=["-js", "-sd", "/data", "--auth", tok],
        )
        port = host_port(cid, "4222/tcp")
        wait_tcp("127.0.0.1", port, 30.0)
        # Create JetStream stream + durable pull consumer (retry while JetStream initializes)
        last_err: Exception | None = None
        for _ in range(30):
            try:
                res = nats_js_req(port, "$JS.API.STREAM.CREATE.ORDERS", {"name": "ORDERS", "subjects": ["orders.>"]}, tok)
                if "config" in res:
                    break
                last_err = RuntimeError(f"unexpected stream create reply: {res}")
            except Exception as e:
                last_err = e
            time.sleep(0.25)
        else:
            raise RuntimeError(f"JetStream not ready: {last_err}")
        res_c = nats_js_req(
            port,
            "$JS.API.CONSUMER.DURABLE.CREATE.ORDERS.dr_pull",
            {"stream_name": "ORDERS", "config": {"durable_name": "dr_pull", "ack_policy": "explicit", "filter_subject": "orders.events"}},
            tok,
        )
        assert "config" in res_c, res_c
        with tempfile.TemporaryDirectory() as td:
            d = pathlib.Path(td)
            src_dir = d / "src" / "default" / "orders"
            src_dir.mkdir(parents=True)
            (src_dir / "seed.jsonl").write_text(
                '{"event_id":1,"symbol":"BTC","amount":100.5}\n'
                '{"event_id":2,"symbol":"ETH","amount":200.25}\n'
                '{"event_id":3,"symbol":"SOL","amount":50.0}\n',
                encoding="utf-8",
            )
            y_sink = d / "to_nats.yaml"
            y_sink.write_text(f"""version: 1
name: wave_b_to_nats
read_mode: full_snapshot
write_mode: append
source:
  kind: files
  path: "{posix(d / 'src')}"
  format: jsonl
  namespace: default
  table: orders
  schema:
    - {{ name: event_id, data_type: i64, nullable: false }}
    - {{ name: symbol, data_type: string, nullable: false }}
    - {{ name: amount, data_type: f64, nullable: false }}
tables:
  include: ["default.orders"]
sink:
  kind: nats
  servers: ["127.0.0.1:{port}"]
  stream: ORDERS
  subject: orders.events
  auth_mode: token
  token: "{tok}"
  format:
    type: jsonl
    columns:
      - {{ name: event_id, data_type: i64, nullable: false }}
      - {{ name: symbol, data_type: string, nullable: false }}
      - {{ name: amount, data_type: f64, nullable: false }}
state:
  checkpoint_dir: "{posix(d / 'ckpt_sink')}"
""", encoding="utf-8")
            _, s_sink = run_doctor_and_job(dr_bin, y_sink)
            assert s_sink["sink_committed_rows"] == 3, s_sink
            info = nats_js_req(port, "$JS.API.STREAM.INFO.ORDERS", {}, tok)
            assert info["state"]["messages"] == 3, info

            out_dir = d / "out"
            y_src = d / "from_nats.yaml"
            y_src.write_text(f"""version: 1
name: wave_b_from_nats
read_mode: full_snapshot
write_mode: append
source:
  kind: nats
  servers: ["127.0.0.1:{port}"]
  stream: ORDERS
  subject: orders.events
  durable_consumer: dr_pull
  auth_mode: token
  token: "{tok}"
  namespace: nats
  table: orders
  format:
    type: jsonl
    columns:
      - {{ name: event_id, data_type: i64, nullable: false }}
      - {{ name: symbol, data_type: string, nullable: false }}
      - {{ name: amount, data_type: f64, nullable: false }}
  batch_size: 100
  ack_wait_ms: 10000
tables:
  include: ["nats.orders"]
sink:
  kind: files
  path: "{posix(out_dir)}"
  format: jsonl
state:
  checkpoint_dir: "{posix(d / 'ckpt_src')}"
""", encoding="utf-8")
            _, s_src = run_doctor_and_job(dr_bin, y_src)
            assert s_src["sink_committed_rows"] == 3, s_src
            rows = read_jsonl_rows(out_dir)
            assert sorted(r["symbol"] for r in rows) == ["BTC", "ETH", "SOL"], rows
            # full_snapshot uses an ephemeral ack_policy=none consumer so durable dr_pull remains untouched!
            cinfo_snap = nats_js_req(port, "$JS.API.CONSUMER.INFO.ORDERS.dr_pull", {}, tok)
            assert cinfo_snap["num_pending"] == 3, cinfo_snap

            # Now verify cdc_only pulls from durable consumer dr_pull and advances ack_floor=3, pending=0!
            out_cdc = d / "out_cdc"
            ckpt_cdc = d / "ckpt_cdc"
            y_cdc = d / "from_nats_cdc.yaml"
            y_cdc.write_text(f"""version: 1
name: wave_b_from_nats_cdc
read_mode: cdc_only
write_mode: append
source:
  kind: nats
  servers: ["127.0.0.1:{port}"]
  stream: ORDERS
  subject: orders.events
  durable_consumer: dr_pull
  auth_mode: token
  token: "{tok}"
  namespace: nats
  table: orders
  format:
    type: jsonl
    columns:
      - {{ name: event_id, data_type: i64, nullable: false }}
      - {{ name: symbol, data_type: string, nullable: false }}
      - {{ name: amount, data_type: f64, nullable: false }}
  batch_size: 100
  ack_wait_ms: 10000
tables:
  include: ["nats.orders"]
sink:
  kind: files
  path: "{posix(out_cdc)}"
  format: jsonl
state:
  checkpoint_dir: "{posix(ckpt_cdc)}"
  poll_interval_ms: 50
  checkpoint_interval_ms: 100
""", encoding="utf-8")
            p = subprocess.Popen([str(dr_bin), "run", str(y_cdc)], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            sp = ckpt_cdc / "status.json"
            deadline = time.monotonic() + 20.0
            while time.monotonic() < deadline:
                if sp.exists():
                    try:
                        st = json.loads(sp.read_text(encoding="utf-8"))
                        if st["iron_ledger"]["sink_committed_rows"] >= 3:
                            break
                    except Exception:
                        pass
                if p.poll() is not None:
                    raise RuntimeError(f"nats cdc_only exited early: {p.communicate()}")
                time.sleep(0.05)
            # Wait briefly for ack_cursor flush
            deadline = time.monotonic() + 10.0
            cinfo = {}
            while time.monotonic() < deadline:
                cinfo = nats_js_req(port, "$JS.API.CONSUMER.INFO.ORDERS.dr_pull", {}, tok)
                if cinfo.get("num_pending") == 0 and cinfo.get("ack_floor", {}).get("stream_seq") == 3:
                    break
                time.sleep(0.1)
            (ckpt_cdc / "stop.trigger").write_bytes(b"")
            p.communicate(timeout=15)
            assert p.returncode == 0
            assert cinfo.get("num_pending") == 0 and cinfo.get("ack_floor", {}).get("stream_seq") == 3, cinfo
            assert sorted(r["symbol"] for r in read_jsonl_rows(out_cdc)) == ["BTC", "ETH", "SOL"]
        return "PASS (doctor + JetStream sink 3 msgs + full_snapshot ephemeral + cdc_only ACKFloor=3, pending=0)"
    finally:
        stop_ephemeral(cid)


# ---------------------------------------------------------------------------
# 3. MariaDB 11 GTID (mariadb:11): snapshot_then_cdc live binlog GTID -> files
# ---------------------------------------------------------------------------
def test_mariadb(dr_bin: pathlib.Path) -> str:
    net = f"dr_maria_{secrets.token_hex(4)}"
    cid = None
    ch_cid = None
    try:
        pw = secrets.token_hex(12)
        run_cmd(["docker", "network", "create", "--label", "deltaring.ephemeral=true", net])
        cid = run_cmd([
            "docker", "run", "-d", "--rm", "--label", "deltaring.ephemeral=true",
            "--network", net, "--network-alias", "mariadb",
            "-p", "127.0.0.1::3306",
            "-e", f"MARIADB_ROOT_PASSWORD={pw}", "-e", "MARIADB_DATABASE=shop",
            "--tmpfs", "/var/lib/mysql:rw,size=384m",
            "mariadb:11",
            "--server-id=11", "--log-bin=mariadb-bin", "--binlog-format=ROW", "--binlog-row-image=FULL", "--gtid-strict-mode=ON",
        ]).stdout.strip()
        ch_cid = run_cmd([
            "docker", "run", "-d", "--rm", "--label", "deltaring.ephemeral=true",
            "--network", net, "--network-alias", "clickhouse",
            "-e", "CLICKHOUSE_DB=analytics", "-e", "CLICKHOUSE_USER=default", "-e", "CLICKHOUSE_PASSWORD=",
            "-e", "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1",
            "--tmpfs", "/var/lib/clickhouse:rw,size=256m",
            "-p", "127.0.0.1::8123",
            "clickhouse/clickhouse-server:24-alpine",
        ]).stdout.strip()
        maria_port = host_port(cid, "3306/tcp")
        ch_port = host_port(ch_cid, "8123/tcp")
        wait_http(f"http://127.0.0.1:{ch_port}/ping", 60.0)
        def msql(sql: str) -> str:
            return run_cmd(["docker", "exec", cid, "mariadb", "-uroot", f"-p{pw}", "-N", "-B", "-e", sql]).stdout.strip()
        deadline = time.monotonic() + 60.0
        while time.monotonic() < deadline:
            r = subprocess.run(["docker", "exec", cid, "mariadb", "-uroot", f"-p{pw}", "-e", "SELECT 1"], capture_output=True)
            if r.returncode == 0:
                break
            time.sleep(0.5)
        else:
            raise RuntimeError("MariaDB 11 did not become ready in 60s")
        msql("CREATE TABLE shop.orders (id BIGINT PRIMARY KEY, sym VARCHAR(16) NOT NULL, price DOUBLE NOT NULL);")
        msql("INSERT INTO shop.orders VALUES (1,'BTC',100.0),(2,'ETH',200.0),(3,'SOL',50.0);")
        with tempfile.TemporaryDirectory() as td:
            d = pathlib.Path(td)
            ckpt = d / "ckpt"
            yml = d / "mariadb_cdc.yaml"
            yml.write_text(f"""version: 1
name: wave_a_mariadb_gtid
read_mode: snapshot_then_cdc
write_mode: upsert
source:
  kind: mysql
  host: 127.0.0.1
  port: {maria_port}
  user: root
  password: "{pw}"
  database: shop
  server_id: 21101
  use_gtid: true
  tls: {{ mode: disable }}
tables:
  include: ["shop.orders"]
sink:
  kind: clickhouse
  endpoints: ["http://127.0.0.1:{ch_port}"]
  database: analytics
  user: default
  engine: collapsing_merge_tree
  sign_column: sign
  order_by: [id]
  tls: {{ mode: disable }}
state:
  checkpoint_dir: "{posix(ckpt)}"
  poll_interval_ms: 50
  checkpoint_interval_ms: 100
""", encoding="utf-8")
            run_doctor_and_job(dr_bin, yml, expect_run=False)
            p = subprocess.Popen([str(dr_bin), "run", str(yml)], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            sp = ckpt / "status.json"
            for _ in range(200):
                if sp.exists():
                    try:
                        st = json.loads(sp.read_text(encoding="utf-8"))
                        if st.get("state") == "streaming" and st["iron_ledger"]["sink_committed_rows"] >= 3:
                            break
                    except Exception:
                        pass
                if p.poll() is not None:
                    raise RuntimeError(f"deltaring exited early: {p.communicate()}")
                time.sleep(0.05)
            else:
                raise RuntimeError("MariaDB job did not enter streaming")
            msql("INSERT INTO shop.orders VALUES (4,'NVDA',900.0); UPDATE shop.orders SET price=125.0 WHERE id=1; DELETE FROM shop.orders WHERE id=3;")
            deadline = time.monotonic() + 15.0
            ch_res = ""
            while time.monotonic() < deadline:
                st_ch, body = http_json("POST", f"http://127.0.0.1:{ch_port}/?query=SELECT%20sum(sign)%2C%20round(sum(price%20*%20sign)%2C%202)%20FROM%20analytics.orders")
                if st_ch == 200 and body.strip() == "3\t1225":
                    ch_res = body.strip()
                    break
                time.sleep(0.2)
            (ckpt / "stop.trigger").write_bytes(b"")
            out, err = p.communicate(timeout=15)
            if p.returncode != 0:
                raise RuntimeError(f"MariaDB CDC failed ({p.returncode}): {err}")
            st = json.loads(sp.read_text(encoding="utf-8"))
            assert ch_res == "3\t1225", f"MariaDB->CH parity mismatch: last={body if 'body' in dir() else ''} status={st}"
        return f"PASS (doctor + MariaDB 11 GTID -> ClickHouse 24 CollapsingMergeTree parity={ch_res}, cursor={st.get('global_min_cursor')})"
    finally:
        stop_ephemeral(cid)
        stop_ephemeral(ch_cid)
        subprocess.run(["docker", "network", "rm", net], capture_output=True)


# ---------------------------------------------------------------------------
# 4. Elasticsearch 8.17.10 single-node: _bulk upsert + partial_update + PIT source
# ---------------------------------------------------------------------------
def test_elasticsearch(dr_bin: pathlib.Path) -> str:
    cid = None
    try:
        cid = start_ephemeral(
            "docker.elastic.co/elasticsearch/elasticsearch:8.17.10",
            env={
                "discovery.type": "single-node",
                "xpack.security.enabled": "false",
                "ES_JAVA_OPTS": "-Xms512m -Xmx512m",
            },
            ports=["9200"],
            extra_args=["--memory=1536m"],
        )
        port = host_port(cid, "9200/tcp")
        base_url = f"http://127.0.0.1:{port}"
        wait_http(f"{base_url}/_cluster/health", 120.0)
        with tempfile.TemporaryDirectory() as td:
            d = pathlib.Path(td)
            src_dir = d / "src" / "default" / "orders_es"
            src_dir.mkdir(parents=True)
            (src_dir / "seed.jsonl").write_text(
                '{"order_id":1,"symbol":"BTC","amount":100.5}\n'
                '{"order_id":2,"symbol":"ETH","amount":200.0}\n'
                '{"order_id":3,"symbol":"SOL","amount":50.25}\n',
                encoding="utf-8",
            )
            y_sink = d / "to_es.yaml"
            y_sink.write_text(f"""version: 1
name: wave_b_to_es
read_mode: full_snapshot
write_mode: upsert
source:
  kind: files
  path: "{posix(d / 'src')}"
  format: jsonl
  namespace: default
  table: orders_es
  pk_columns: [order_id]
  schema:
    - {{ name: order_id, data_type: i64, nullable: false }}
    - {{ name: symbol, data_type: string, nullable: false }}
    - {{ name: amount, data_type: f64, nullable: false }}
tables:
  include: ["default.orders_es"]
sink:
  kind: elasticsearch
  endpoints: ["{base_url}"]
  auth_mode: none
  id_columns: [order_id]
  refresh: "true"
  parallel_workers: 2
state:
  checkpoint_dir: "{posix(d / 'ckpt_sink')}"
""", encoding="utf-8")
            _, s_sink = run_doctor_and_job(dr_bin, y_sink)
            assert s_sink["sink_committed_rows"] == 3, s_sink
            st, body = http_json("GET", f"{base_url}/orders_es/_search?size=10")
            assert st == 200, body
            hits = json.loads(body)["hits"]["hits"]
            assert len(hits) == 3, hits

            out_dir = d / "out_es"
            y_src = d / "from_es.yaml"
            y_src.write_text(f"""version: 1
name: wave_b_from_es
read_mode: full_snapshot
write_mode: append
source:
  kind: elasticsearch
  endpoints: ["{base_url}"]
  index: orders_es
  auth_mode: none
  slices: 2
  page_size: 2
tables:
  include: ["elasticsearch.orders_es"]
sink:
  kind: files
  path: "{posix(out_dir)}"
  format: jsonl
state:
  checkpoint_dir: "{posix(d / 'ckpt_src')}"
""", encoding="utf-8")
            _, s_src = run_doctor_and_job(dr_bin, y_src)
            assert s_src["sink_committed_rows"] == 3, s_src
            rows = read_jsonl_rows(out_dir)
            assert sorted(r["symbol"] for r in rows) == ["BTC", "ETH", "SOL"], rows
        return "PASS (doctor + ES 8.17 _bulk 3 docs + PIT/search_after 2-slice readback)"
    finally:
        stop_ephemeral(cid)


# ---------------------------------------------------------------------------
# 5. Redpanda (single container: Kafka + Schema Registry) Avro wire header check
# ---------------------------------------------------------------------------
def _encode_zigzag_varint(n: int) -> bytes:
    z = (n << 1) ^ (n >> 63)
    out = bytearray()
    while z >= 0x80:
        out.append((z & 0x7F) | 0x80)
        z >>= 7
    out.append(z)
    return bytes(out)


def _encode_avro_str(s: str) -> bytes:
    b = s.encode("utf-8")
    return _encode_zigzag_varint(len(b)) + b


def _kafka_produce_single(host: str, port: int, topic: str, key: bytes, val: bytes) -> None:
    """Minimal Kafka Produce v3 (acks=1) RecordBatch v2 producer using stdlib only."""
    import zlib
    # Record v0: len(varint) + attr(0) + ts_delta(0) + off_delta(0) + key + val + hdr_count(0)
    rec_body = b"\x00" + _encode_zigzag_varint(0) + _encode_zigzag_varint(0)
    rec_body += _encode_zigzag_varint(len(key)) + key
    rec_body += _encode_zigzag_varint(len(val)) + val
    rec_body += _encode_zigzag_varint(0)
    rec = _encode_zigzag_varint(len(rec_body)) + rec_body

    now_ms = int(time.time() * 1000)
    # RecordBatch v2 fields after crc (attr..records)
    after_crc = (
        struct.pack(">hiqqqhii", 0, 0, now_ms, now_ms, -1, -1, -1, 1) + rec
    )
    # Pure-python CRC32C (Castagnoli)
    crc = _crc32c(after_crc)
    batch = struct.pack(">qiibI", 0, 4 + 1 + 4 + len(after_crc), 0, 2, crc) + after_crc

    def _s16(s: str) -> bytes:
        b = s.encode("utf-8")
        return struct.pack(">h", len(b)) + b

    # ProduceRequest v3: transactional_id(null), acks=1, timeout=5000, [topic, [partition=0, batch]]
    req = struct.pack(">hhi", 0, 3, 1) + _s16("py")
    req += struct.pack(">hhii", -1, 1, 5000, 1) + _s16(topic)
    req += struct.pack(">iii", 1, 0, len(batch)) + batch
    with socket.create_connection((host, port), timeout=10.0) as sock:
        sock.sendall(struct.pack(">i", len(req)) + req)
        hdr = b""
        while len(hdr) < 4:
            hdr += sock.recv(4 - len(hdr))
        rlen = struct.unpack(">i", hdr)[0]
        resp = b""
        while len(resp) < rlen:
            resp += sock.recv(rlen - len(resp))
        # Parse error code at offset: corr_id(4) + topics_len(4) + tname_len(2)+tname + parts_len(4)+part(4)+err(2)
        off = 4 + 4 + 2 + len(topic) + 4 + 4
        err_code = struct.unpack(">h", resp[off:off + 2])[0]
        assert err_code == 0, f"Kafka Produce failed with error_code={err_code}"


def _crc32c(data: bytes) -> int:
    crc = 0xFFFFFFFF
    for b in data:
        crc ^= b
        for _ in range(8):
            crc = (crc >> 1) ^ 0x82F63B78 if (crc & 1) else (crc >> 1)
    return crc ^ 0xFFFFFFFF


def test_redpanda_schema_registry(dr_bin: pathlib.Path) -> str:
    cid = None
    try:
        # Pick free host port so --advertise-kafka-addr matches the exact published port!
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            kport = s.getsockname()[1]
        cid = run_cmd([
            "docker", "run", "-d", "--rm", "--label", "deltaring.ephemeral=true",
            "-p", f"127.0.0.1:{kport}:19092", "-p", "127.0.0.1::8081",
            "redpandadata/redpanda:v24.3.6",
            "redpanda", "start", "--mode", "dev-container", "--smp", "1", "--memory", "512M",
            "--overprovisioned",
            "--kafka-addr", "internal://0.0.0.0:9092,external://0.0.0.0:19092",
            "--advertise-kafka-addr", f"internal://127.0.0.1:9092,external://127.0.0.1:{kport}",
            "--schema-registry-addr", "internal://0.0.0.0:8081",
        ], timeout=600.0).stdout.strip()
        srport = host_port(cid, "8081/tcp")
        sr_url = f"http://127.0.0.1:{srport}"
        wait_http(f"{sr_url}/subjects", 90.0)
        wait_tcp("127.0.0.1", kport, 60.0)
        run_cmd(["docker", "exec", cid, "rpk", "topic", "create", "orders_sr", "-p", "1"])

        avro_schema = json.dumps({
            "type": "record",
            "name": "Order",
            "namespace": "com.acme",
            "fields": [
                {"name": "order_id", "type": "long"},
                {"name": "symbol", "type": "string"},
                {"name": "amount", "type": "double"},
            ],
        })
        st, body = http_json("POST", f"{sr_url}/subjects/orders_sr-value/versions", {"schemaType": "AVRO", "schema": avro_schema})
        assert st == 200, (st, body)
        schema_id = json.loads(body)["id"]
        for oid, sym, amt in [(1, "BTC", 100.5), (2, "ETH", 200.25), (3, "SOL", 50.0)]:
            val = b"\x00" + struct.pack(">I", schema_id) + _encode_zigzag_varint(oid) + _encode_avro_str(sym) + struct.pack("<d", amt)
            _kafka_produce_single("127.0.0.1", kport, "orders_sr", str(oid).encode(), val)

        with tempfile.TemporaryDirectory() as td:
            d = pathlib.Path(td)
            out_dir = d / "out_sr"
            yml = d / "sr_to_files.yaml"
            yml.write_text(f"""version: 1
name: wave_b_kafka_sr_avro
read_mode: full_snapshot
write_mode: append
source:
  kind: kafka
  brokers: ["127.0.0.1:{kport}"]
  topics: ["orders_sr"]
  start_offset: earliest
  read_committed: true
  pk_columns: [order_id]
  schema_registry:
    urls: ["{sr_url}"]
    auth_mode: none
    subject_strategy: topic_name
  format:
    type: schema_registry
    schema_type: auto
tables:
  include: ["kafka.orders_sr"]
sink:
  kind: files
  path: "{posix(out_dir)}"
  format: jsonl
state:
  checkpoint_dir: "{posix(d / 'ckpt_sr')}"
""", encoding="utf-8")
            _, s = run_doctor_and_job(dr_bin, yml)
            assert s["sink_committed_rows"] == 3, s
            rows = read_jsonl_rows(out_dir)
            assert sorted(r["symbol"] for r in rows) == ["BTC", "ETH", "SOL"], rows
        return f"PASS (doctor + Redpanda Kafka + Schema Registry Avro schema_id={schema_id}, 3 rows decoded)"
    finally:
        stop_ephemeral(cid)


# ---------------------------------------------------------------------------
# 6. Iceberg REST Catalog (apache/iceberg-rest-fixture) + SeaweedFS S3
# ---------------------------------------------------------------------------
def test_iceberg_rest(dr_bin: pathlib.Path) -> str:
    net = f"dr_rest_{secrets.token_hex(4)}"
    s3_cid = None
    rest_cid = None
    try:
        run_cmd(["docker", "network", "create", "--label", "deltaring.ephemeral=true", net])
        s3_cid = run_cmd([
            "docker", "run", "-d", "--rm", "--label", "deltaring.ephemeral=true",
            "--network", net, "--network-alias", "s3",
            "--tmpfs", "/data:rw,size=256m",
            "-p", "127.0.0.1::8333",
            "chrislusf/seaweedfs:latest",
            "server", "-s3", "-s3.port=8333", "-dir=/data",
        ]).stdout.strip()
        s3_port = host_port(s3_cid, "8333/tcp")
        wait_http(f"http://127.0.0.1:{s3_port}/status", 45.0)
        # Create bucket via S3 PUT
        req = urllib.request.Request(f"http://127.0.0.1:{s3_port}/warehouse", method="PUT")
        urllib.request.urlopen(req, timeout=10.0).read()

        rest_cid = run_cmd([
            "docker", "run", "-d", "--rm", "--label", "deltaring.ephemeral=true",
            "--network", net,
            "-p", "127.0.0.1::8181",
            "-e", "AWS_ACCESS_KEY_ID=any",
            "-e", "AWS_SECRET_ACCESS_KEY=any",
            "-e", "AWS_REGION=us-east-1",
            "-e", "CATALOG_WAREHOUSE=s3://warehouse/",
            "-e", "CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO",
            "-e", "CATALOG_S3_ENDPOINT=http://s3:8333",
            "-e", "CATALOG_S3_PATH__STYLE__ACCESS=true",
            "apache/iceberg-rest-fixture:1.9.2",
        ], timeout=600.0).stdout.strip()
        rest_port = host_port(rest_cid, "8181/tcp")
        rest_url = f"http://127.0.0.1:{rest_port}"
        wait_http(f"{rest_url}/v1/config", 60.0)
        st, body = http_json("POST", f"{rest_url}/v1/namespaces", {"namespace": ["lake"]})
        assert st in (200, 409), (st, body)

        with tempfile.TemporaryDirectory() as td:
            d = pathlib.Path(td)
            src_dir = d / "src" / "default" / "orders_rest"
            src_dir.mkdir(parents=True)
            (src_dir / "seed.jsonl").write_text(
                '{"order_id":1,"symbol":"BTC","amount":100.5}\n'
                '{"order_id":2,"symbol":"ETH","amount":200.25}\n',
                encoding="utf-8",
            )
            y_sink = d / "to_rest.yaml"
            y_sink.write_text(f"""version: 1
name: wave_a_to_iceberg_rest
read_mode: full_snapshot
write_mode: append
source:
  kind: files
  path: "{posix(d / 'src')}"
  format: jsonl
  namespace: default
  table: orders_rest
  schema:
    - {{ name: order_id, data_type: i64, nullable: false }}
    - {{ name: symbol, data_type: string, nullable: false }}
    - {{ name: amount, data_type: f64, nullable: false }}
tables:
  include: ["default.orders_rest"]
sink:
  kind: iceberg_rest
  uri: "{rest_url}"
  auth_mode: none
  target_namespace: lake
  s3:
    endpoint: "http://127.0.0.1:{s3_port}"
    bucket: warehouse
    region: us-east-1
    addressing_style: path
    auth_mode: static
    access_key: any
    secret_key: any
state:
  checkpoint_dir: "{posix(d / 'ckpt_sink')}"
""", encoding="utf-8")
            _, s_sink = run_doctor_and_job(dr_bin, y_sink)
            assert s_sink["sink_committed_rows"] == 2, s_sink

            out_dir = d / "out_rest"
            y_src = d / "from_rest.yaml"
            y_src.write_text(f"""version: 1
name: wave_a_from_iceberg_rest
read_mode: full_snapshot
write_mode: append
source:
  kind: iceberg_rest
  uri: "{rest_url}"
  auth_mode: none
  namespace: lake
  table: orders_rest
  s3:
    endpoint: "http://127.0.0.1:{s3_port}"
    bucket: warehouse
    region: us-east-1
    addressing_style: path
    auth_mode: static
    access_key: any
    secret_key: any
tables:
  include: ["lake.orders_rest"]
sink:
  kind: files
  path: "{posix(out_dir)}"
  format: jsonl
state:
  checkpoint_dir: "{posix(d / 'ckpt_src')}"
""", encoding="utf-8")
            _, s_src = run_doctor_and_job(dr_bin, y_src)
            assert s_src["sink_committed_rows"] == 2, s_src
            rows = read_jsonl_rows(out_dir)
            assert sorted(r["symbol"] for r in rows) == ["BTC", "ETH"], rows
        return "PASS (doctor + Iceberg REST Catalog + SeaweedFS S3 write & readback 2 rows)"
    finally:
        stop_ephemeral(rest_cid)
        stop_ephemeral(s3_cid)
        subprocess.run(["docker", "network", "rm", net], capture_output=True)


TESTS = {
    "redis": test_redis,
    "nats": test_nats,
    "mariadb": test_mariadb,
    "elasticsearch": test_elasticsearch,
    "redpanda_sr": test_redpanda_schema_registry,
    "iceberg_rest": test_iceberg_rest,
}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bin", type=pathlib.Path, default=DEFAULT_BIN)
    parser.add_argument("--only", default="all", help="comma-separated subset or 'all'")
    args = parser.parse_args()
    selected = list(TESTS.keys()) if args.only == "all" else [x.strip() for x in args.only.split(",") if x.strip()]
    failures = 0
    for name in selected:
        t0 = time.monotonic()
        print(f"\n=== [WAVE A/B LIVE] {name} ===", flush=True)
        try:
            msg = TESTS[name](args.bin)
            print(f"[PASS] {name} ({time.monotonic() - t0:.1f}s): {msg}", flush=True)
        except Exception as exc:
            failures += 1
            print(f"[FAIL] {name} ({time.monotonic() - t0:.1f}s): {exc}", flush=True)
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
