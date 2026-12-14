# DeltaRing

**English** | [简体中文](README.zh-CN.md)

**DeltaRing** is a single-binary, zero-serialization streaming + batch incremental sync and stateful compute microkernel built on **Safe Rust**, **Apache Arrow (`60.2`)**, and **DBSP $\mathbb{Z}$-set algebra** (`deltaring` CLI + lightweight `deltaringd` edge runner + `deltaring-mongo-sidecar`).

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-1.85%2B-orange.svg)](rust-toolchain.toml)

---

## Quick Start (Single-Job Process Model)

DeltaRing runs strictly as **one job per OS process** (no idle multi-tenant session server):
- **Batch jobs (`full_snapshot` / `incremental_batch`)** commit, verify the 5-term Iron Ledger, print a JSON exit summary, and immediately `exit(0)`.
- **Streaming jobs (`cdc_only` / `snapshot_then_cdc`)** run in the foreground (multiplexing `200+` tables over one replication connection) for `systemd` / Docker / Kubernetes supervision, supporting graceful `SIGTERM`/`SIGINT` checkpoint drain and `< 5 ms` `SIGHUP` Wasm/table hot-reload.

### 1. Build & Verify

```bash
# Run full workspace unit & real integration tests
cargo test --workspace --all-features

# Run built-in offline microkernel self-check
cargo run -p deltaringd -- --self-check

# Build edge single binary (< 25 MiB; zero tokio / datafusion / gateway)
cargo build --profile release-edge -p deltaringd --no-default-features
```

### 2. Run a Declarative `job.yaml` (Zero Rust Code Required)

```yaml
# orders_cdc.yaml
version: 1
name: pg_orders_to_iceberg
pipeline_id: 1
read_mode: snapshot_then_cdc
write_mode: upsert

source:
  kind: postgres
  host: 127.0.0.1
  port: 5432
  user: postgres
  password: "${ENV:PG_PASSWORD}"
  database: shop
  slot_name: deltaring_orders_slot
  publication: orders_pub

tables:
  include:
    - public.orders
    - public.order_items

sink:
  kind: iceberg
  path: ./data/iceberg_warehouse
  target_namespace: lake

state:
  checkpoint_dir: ./data/ckpt_orders
```

```bash
# Preflight-check source/sink privileges, REPLICA IDENTITY, PKs & disk headroom
deltaring doctor orders_cdc.yaml

# Dry-run sample batches with zero sink/checkpoint writes
deltaring dry-run orders_cdc.yaml --limit 20

# Execute job directly (batch exits 0; streaming runs foreground for systemd/Docker)
deltaring run orders_cdc.yaml

# Or precompile for < 25 MiB edge nodes (zero SQL compiler on target host)
deltaring compile orders_cdc.yaml -o orders_cdc.pb --discover-schemas --embed-wasm
deltaringd run orders_cdc.pb
```

### 3. Production Operations & Commercial CLI Commands

```bash
# Inspect live/last status & 5-term Iron Ledger from atomic status.json
deltaring status orders_cdc.yaml --json

# Compare two job configs against existing checkpoint/ring snapshots before rollout
deltaring diff orders_v1.yaml orders_v2.yaml

# Inspect, export, or replay rolling Zstd Parquet DLQ records after fixing downstream schema
deltaring dlq list orders_cdc.yaml --limit 50
deltaring dlq replay --job orders_cdc.yaml --table public.orders

# Recover a single Quarantined table without rescanning healthy tables
deltaring recover-table orders_cdc.yaml --table public.orders

# [C1] Zero-scan 65,536-VNode financial reconciliation report & targeted single-bucket repair
deltaring reconcile orders_cdc.yaml --format json --out report.json --repair

# [C4] JVM-free single-binary Iceberg small-file & Equality Delete compaction + orphan GC
deltaring compact orders_cdc.yaml --target-file-mb 128 --keep-snapshots 5 --gc-orphans

# [C3] Fork prod snapshot + recorded L0 callout cache to shadow-diff candidate SQL/Wasm (0 prod writes, 0 API spend)
deltaring shadow-diff --baseline orders_v1.yaml --candidate orders_v2.yaml --fail-on-diff

# Compile stateful ANSI SELECT SQL / eject standalone Safe Rust / validate Wasm ABI v2
deltaring compile --sql "SELECT symbol, price / volume AS unit_px FROM ticks WHERE volume > 0.0" \
  --table "ticks:symbol:utf8,price:f64,volume:f64" -o plan.pb
deltaring eject --plan plan.pb -o cartridge.rs
deltaring validate-wasm my_operator.wasm --max-memory-mb 16 --json
```

---

## 1. Performance & Measured Benchmarks

All metrics below are measured on `--release` (`-O3`) builds via `scripts/verify_release_gates.ps1`:

| Benchmark / Gate | Measured Result | Target / Red-Line |
| :--- | :--- | :--- |
| **Cross-thread micro-batch ring latency** (`rtrb` SPSC, `batch=64`) | **`P50 = 4.00 µs`** · **`P99 = 9.40 µs`** | `< 2,000 µs` (`2 ms`) |
| **1M-key stateful operator throughput** (`1,048,576` keys, SoA + ROF) | **`6.61 M rows/s`** (`158.9 ms`, single core) | **`8.66x`** vs text `HashMap` · **`1.41x`** vs 16B binary `HashMap` |
| **32-group `VNode` paged CoW snapshot freeze** (`1,048,576` keys) | **`6.80 µs`** per group, **`2.73%`** CoW page copy | `< 3%` memory delta, strict `Read-Your-Writes` |
| **Stream vs Batch bit-exact determinism** (`batch=64` vs `batch=16,384`) | **`100% MATCH`** (`0x9486fd006a4258e9`) | Bit-identical across dirty rows, retractions, heartbeats & DDL |
| **Connector fast paths & 200-table VOQ** (`connector_stage2_bench`) | Splice **`835 M/s`** · `__op` **`276 M/s`** · VOQ-200 **`136 M/s`** · 32k-VNode FP **`8.43 M/s`** (`diff 23.4 µs`) | Zero-copy Arrow `StringView` / `BinaryView` |
| **Edge single-binary footprint** (`release-edge`, `--no-default-features`) | **`19.51 MiB`** (`deltaringd`) · **`7.84 MiB`** (`deltaring-mongo-sidecar`) | Zero `tokio` / `datafusion-*` / `deltaring-gateway`, `< 25 MiB` |
| **Sustained endurance stability** (`T4 --release`, 317 epochs) | `RSS 10.68 -> 11.99 MiB` · `FD 105 -> 99` · `0` ledger errors | Zero leaks under 200-table VOQ + Ring + GC + Sidecar + Callout |

---

## 2. Supported Source, Sink & Extension Matrix

### Native Pure Safe-Rust & Isolated Connectors

| Engine / Protocol | Source Capabilities | Sink & Commit Guarantee | Runtime Track |
| :--- | :--- | :--- | :--- |
| **PostgreSQL 16** | `SCRAM-SHA-256`/`MD5`, `ctid`/`(tableoid,ctid)` keyless & PK splits, `pgoutput` v1/v2 streaming txns + savepoints, partitioned root folding, TOAST cache, logical heartbeat | Micro-batch SQL & `COPY (FORMAT BINARY)` staging (`SingleTxnLedger` / `Prepared2Pc`), orphan `UNLOGGED` startup GC | Native Safe Rust |
| **MySQL 8.0 / MariaDB** | `caching_sha2_password` RSA-OAEP & `mysql_native_password`, composite-PK splits, Binlog Row v2 / MySQL & MariaDB GTID, Zstd `Transaction_payload_event`, shadow-table filter, failover GTID re-seek | `ON DUPLICATE KEY UPDATE`, partial updates, safe online DDL (`SingleTxnLedger` / `Xa2Pc`) | Native Safe Rust |
| **Apache Kafka 3.9+** | Pure-Rust wire (`Metadata/ListOffsets/Fetch`, zero `rdkafka`), `SASL/PLAIN` & `SCRAM-SHA-256`, `None/Snappy/LZ4/Zstd`, dynamic partition expansion, `READ_COMMITTED`, 5 columnar codecs (`CDC JSON`/`JSONL`/`CSV`/`Arrow IPC`/dynamic `Protobuf`) | Idempotent & transactional `Produce` (`IdempotentReplay` + `InFlightEpochFence`) | Native Safe Rust |
| **Apache Iceberg v2 & Object Storage Files** | Local FS, pure-Rust S3 SigV4 (`If-None-Match` CAS), Iceberg REST Catalog, hidden partitions (`bucket`/`truncate`/`day`/`hour`), Equality Delete MoR reads, incremental Parquet/CSV files | Parquet data + Equality Delete files, `AtomicCas`, `deltaring compact` small-file & delete compactor + fail-closed orphan GC | Native Safe Rust |
| **ClickHouse 24+** | Keyset-split `ClickHouseSource` (`FORMAT ArrowStream`), C1 `reconcile`-compatible | Direct Z-set `+1/-1` -> `CollapsingMergeTree` / `VersionedCollapsingMergeTree` `Sign` (zero HashMap folding), `ReplacingMergeTree`, `insert_deduplication_token` + `non_replicated_deduplication_window` | Native Safe Rust |
| **StarRocks / Apache Doris** | Parallel split `OlapSource` | Multi-FE HA failover, live `DESCRIBE` reflection, dynamic date partitions, zero-HashMap `__op` HTTP/1.1 `TwoPhase` Stream Load | Native Safe Rust |
| **MongoDB 7** | Standalone `deltaring-mongo-sidecar` (`OP_MSG`, `SCRAM-SHA-256`, bijective Extended JSON v2 & BID `Decimal128`), mixed `_id` splits, `_overflow_json(128)`, Change Streams `resumeAfter` | Idempotent ordered `bulkWrite` + `InFlightEpochFence` | Isolated IPC Sidecar |
| **Oracle / SQL Server** | `AdbcSqlBridge` (`SubprocessSidecar` default for C drivers), Oracle `AS OF SCN` / `ROWID`, MSSQL `SNAPSHOT` / `MIN_ACTIVE_ROWVERSION()-1`, chunked LOB + 1-bit DLQ, CDC sidecar framing | Dialect `MERGE INTO` / `DELETE` / staging (`AdbcDialectSink`) | ADBC + IPC Sidecar |

### Compute, Privacy & External Enrichment Extensions
- **Stateful ANSI `SELECT` SQL (`deltaring-plan`)**: `INNER` / `LEFT JOIN` (distinct-PK `SIDE_RCNT`), compile-time causal `AS OF JOIN` (`t_right <= t_left`), `TUMBLE` / `HOP` event-time windows, `ROW_NUMBER() = 1` dedup, watermark-driven State TTL, and one-click `eject` to Safe Rust.
- **Stateless Multi-Column Wasm (`deltaring-wasm`)**: Arrow C ABI v2 (`Int64`, `Float64`, `Decimal128`, `Timestamp`, `Utf8View`, `BinaryView`, mandatory `deltaring_reset_arena`, `< 5 ms` hot-swap, `ffi_guard.rs <= 150L` sole `unsafe` boundary; see [examples/wasm-guest-v2](examples/wasm-guest-v2)).
- **In-Flight Privacy Masking (`C2`)**: Zero-copy deterministic cross-table HMAC tokenization (50-table `JOIN` parity), format-preserving masks, JSON path masking, and restart-persistent `NewColumnPolicy` (`allow | mask_default | pause_table`).
- **Generic HTTP/JSON Micro-Batch Callout (`P4`) & Shadow Diff (`C3`)**: 64-row coalesced sync HTTP enrichment with hard `SessionBudgetGuard` quota + L0 deterministic cache (`callout_l0.bin`) replayed offline with zero API spend by `deltaring shadow-diff`.

---

## 3. Verification & Release Gate Scripts

```powershell
# Full automated release gate (static <=400L/2-unsafe/DAG, clippy, tests, <25MiB edge binary, T5 benches, T4 endurance, 6 live Docker engines)
powershell -ExecutionPolicy Bypass -File scripts/verify_release_gates.ps1

# Fast offline/local gate without Docker containers
powershell -ExecutionPolicy Bypass -File scripts/verify_release_gates.ps1 -SkipDocker -SkipExternalReaders

# Full local real-integration test suite (ephemeral --tmpfs containers, verified containers=0 volumes=0)
powershell -ExecutionPolicy Bypass -File scripts/run_all_local_real_tests.ps1
```

---

## 4. Documentation & License

- [Product Maturity Checklist](docs/PRODUCT_MATURITY_CHECKLIST.md) · [Workspace & Dependency DAG](docs/architecture/DIRECTORY_DESIGN.md) · [Connector Architecture](docs/architecture/CONNECTOR_ARCHITECTURE.md)
- [Sidecar IPC Protocol (`DIPC` v1)](docs/SIDECAR_PROTOCOL.md) · [Real Integration Test Plan](docs/REAL_INTEGRATION_TEST_PLAN.md) · [Contributor & Kernel Invariants](AGENTS.md)
- **License**: [Apache License, Version 2.0](LICENSE)
