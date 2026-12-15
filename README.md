# DeltaRing

**English** | [简体中文](README.zh-CN.md)

**DeltaRing** is a speed-first, zero-serialization streaming + batch incremental sync and stateful compute microkernel built on **Safe Rust**, **Apache Arrow (`60.2`)**, and **DBSP $\mathbb{Z}$-set algebra** (`deltaring` full CLI + `deltaringd` single-job runner + `deltaring-mongo-sidecar` isolated official MongoDB worker).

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

# Build maximum-speed unified release binaries (opt-level=3, fat LTO, Linux default jemalloc)
cargo build --profile release-max -p deltaring-cli -p deltaringd -p deltaring-mongo-sidecar

# Optional: build multi-stage Debian minimal container image (ships deltaring, deltaringd, deltaring-mongo-sidecar)
docker build --build-arg TARGET_CPU=x86-64-v3 -t deltaring:latest .
```

### 2. Run a Declarative `job.yaml` (Zero Rust Code Required)

Curated, CI-validated production templates (with native `rustls` TLS/HTTPS & `${ENV:...}` secrets) live in [examples/jobs/](examples/jobs/):
- [pg_to_iceberg_tls.yaml](examples/jobs/pg_to_iceberg_tls.yaml) — PostgreSQL 16 TLS `verify_full` -> Iceberg v2 S3 HTTPS + auto `compact`
- [mysql_to_clickhouse.yaml](examples/jobs/mysql_to_clickhouse.yaml) — MySQL 8 GTID TLS -> ClickHouse 24+ HTTPS `CollapsingMergeTree`
- [kafka_to_postgres.yaml](examples/jobs/kafka_to_postgres.yaml) — Kafka TLS + SASL `SCRAM-SHA-256` -> PostgreSQL 2PC + `C2` privacy masking
- [mongo_to_iceberg.yaml](examples/jobs/mongo_to_iceberg.yaml) — MongoDB 7 Sidecar TLS -> Iceberg v2 (local/S3)
- [pg_reconcile_and_shadow.yaml](examples/jobs/pg_reconcile_and_shadow.yaml) — PG -> PG with `C1` reconcile + SQL transform + `P4` HTTPS micro-batch callout

```bash
# Preflight-check source/sink TLS, privileges, REPLICA IDENTITY, PKs & disk headroom
deltaring doctor examples/jobs/pg_to_iceberg_tls.yaml

# Dry-run sample batches with zero sink/checkpoint writes
deltaring dry-run examples/jobs/pg_to_iceberg_tls.yaml --limit 20

# Execute job directly (batch exits 0; streaming runs foreground for systemd/Docker)
deltaring run examples/jobs/pg_to_iceberg_tls.yaml

# Or precompile a job.pb bundle (embeds SQL topology + Wasm) for deterministic deployment
deltaring compile examples/jobs/pg_to_iceberg_tls.yaml -o orders_cdc.pb --discover-schemas --embed-wasm
deltaringd run orders_cdc.pb
```

For Linux hosts managed by `systemd`, install the hardened unit template [deploy/systemd/deltaring@.service](deploy/systemd/deltaring@.service).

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

All metrics below are measured on `--release` (`-O3`, `lto="thin"`, `codegen-units=1`) builds via `scripts/verify_release_gates.ps1`:

| Benchmark / Gate | Measured Result | Target / Red-Line |
| :--- | :--- | :--- |
| **Cross-thread micro-batch ring latency** (`rtrb` SPSC, `batch=64`) | **`P50 = 4.10 µs`** · **`P99 = 4.70–5.30 µs`** | `< 2,000 µs` (`2 ms`) |
| **1M-key stateful operator throughput** (`1,048,576` keys, SoA + ROF) | **`5.73 M rows/s`** median (**`6.17 M/s`** peak) | Single-core zero-SerDe execution |
| **32-group `VNode` paged CoW snapshot freeze** (`1,048,576` keys) | **`5.3–6.7 µs`** freeze · **`2.73%`** CoW page copy | `< 3%` memory delta, strict `Read-Your-Writes` |
| **Stream vs Batch bit-exact determinism** (`batch=64` vs `batch=16,384`) | **`100% MATCH`** (`0x9486fd006a4258e9`) | Bit-identical across dirty rows, retractions, heartbeats & DDL |
| **Connector fast paths & 200-table VOQ** (`connector_stage2_bench`) | Splice **`870 M/s`** · `__op` **`296 M/s`** · Path C **`2.49 M/s`** · VOQ-200 **`141 M/s`** · 32k-VNode FP **`7.88 M/s`** | Zero-copy Arrow `StringView` / `BinaryView` |
| **Hardware crypto, columnar PG & pooled HTTP** (`--release` probes) | PG text **`8.50 M/s`** (`49.7x`) · C2 HMAC **`8.83 M/s`** (`11.5x`) · Kafka CRC32C **`20.3 GB/s`** (`42.2x`) · Chunked **`326 MB/s`** (`23.9x`) | Pure-Rust `rustls`/`ring`, `ureq` Keep-Alive pool, zero `aws-lc-rs`/`openssl-sys` |
| **Unified speed-first build profile** (`--profile release-max`) | `opt-level=3`, `lto="thin"`, `panic="abort"`, Linux `jemalloc` | `deltaringd` `50.95 MiB`, `deltaring` `54.15 MiB`, `deltaring-mongo-sidecar` `14.48 MiB` |
| **Sustained endurance stability** (`T4 --release`, 322 epochs) | `RSS 11.49 -> 12.47 MiB` · `0` ledger errors | Zero leaks under 200-table VOQ + Ring + GC + Sidecar + Callout |

---

## 2. Supported Source, Sink & Extension Matrix

All database, broker, lakehouse, webhook, and HTTP callout endpoints support unified native **`rustls` (`ring` backend) TLS 1.2/1.3 & mTLS** (`disable | prefer | require/verify_full | verify_ca | insecure_skip_verify`), pooled Keep-Alive sync HTTP/HTTPS (`ureq`), and hardware-accelerated crypto/CRC (`sha2`, `hmac`, `pbkdf2`, `rsa`, `crc32c`, `crc32fast`).

| Engine / Protocol | Source Capabilities | Sink & Commit Guarantee | Runtime Track |
| :--- | :--- | :--- | :--- |
| **PostgreSQL 16** | TLS `SSLRequest` + `SCRAM-SHA-256`/`MD5`, `ctid`/`(tableoid,ctid)` keyless & PK splits, columnar text decode, `pgoutput` v1/v2 streaming txns + savepoints, partitioned root folding, TOAST cache, logical heartbeat | Micro-batch SQL & `COPY (FORMAT BINARY)` staging (`SingleTxnLedger` / `Prepared2Pc`), orphan `UNLOGGED` startup GC | Native Safe Rust |
| **MySQL 8.0 / MariaDB** | TLS `CLIENT_SSL` + `caching_sha2_password` RSA-OAEP & `mysql_native_password`, composite-PK splits, Binlog Row v2 / MySQL & MariaDB GTID, Zstd `Transaction_payload_event`, shadow-table filter, failover GTID re-seek | `ON DUPLICATE KEY UPDATE`, partial updates, safe online DDL (`SingleTxnLedger` / `Xa2Pc`) | Native Safe Rust |
| **Apache Kafka 3.9+** | Pure-Rust wire + TLS (`Metadata/ListOffsets/Fetch`, zero `rdkafka`), `SASL/PLAIN` & `SCRAM-SHA-256`, `None/Snappy/LZ4/Zstd`, dynamic partition expansion, `READ_COMMITTED`, 5 columnar codecs (`CDC JSON`/`JSONL`/`CSV`/`Arrow IPC`/dynamic `Protobuf`) | Idempotent & transactional `Produce` (`IdempotentReplay` + `InFlightEpochFence`) | Native Safe Rust |
| **Apache Iceberg v2 & Object Storage Files** | Local FS, pooled HTTPS S3 SigV4 (`If-None-Match` CAS), Iceberg REST Catalog, hidden partitions (`bucket`/`truncate`/`day`/`hour`), Equality Delete MoR reads, incremental Parquet/CSV files | Parallel multi-partition S3 Parquet data + Equality Delete uploads, `AtomicCas`, `deltaring compact` small-file & delete compactor + fail-closed orphan GC | Native Safe Rust |
| **ClickHouse 24+** | Pooled HTTPS keyset-split `ClickHouseSource` (`FORMAT ArrowStream`), C1 `reconcile`-compatible | Coalesced `ArrowStream` POST; direct Z-set `+1/-1` -> `CollapsingMergeTree` / `VersionedCollapsingMergeTree` `Sign` (zero HashMap folding), `ReplacingMergeTree`, `insert_deduplication_token` | Native Safe Rust |
| **StarRocks / Apache Doris** | Parallel split `OlapSource` (TLS) | Multi-FE HA failover, live `DESCRIBE` reflection, dynamic date partitions, zero-HashMap `__op` pooled HTTP/HTTPS `TwoPhase` Stream Load | Native Safe Rust |
| **MongoDB 7** | Standalone `deltaring-mongo-sidecar` powered by official `mongodb = "=3.6.0"` + `bson 3.1` (TLS, `SCRAM-SHA-256`, Canonical ExtJSON v2 & `Decimal128`, `--doctor` probe), mixed `_id` splits, `_overflow_json(128)`, Change Streams `resumeAfter` | Idempotent ordered `bulkWrite` + `InFlightEpochFence` | Isolated IPC Sidecar |
| **Oracle / SQL Server** | `AdbcSqlBridge` (`SubprocessSidecar` default for C drivers), Oracle `AS OF SCN` / `ROWID`, MSSQL `SNAPSHOT` / `MIN_ACTIVE_ROWVERSION()-1`, chunked LOB + 1-bit DLQ, CDC sidecar framing | Dialect `MERGE INTO` / `DELETE` / staging (`AdbcDialectSink`) | ADBC + IPC Sidecar |

### Compute, Privacy & External Enrichment Extensions
- **Stateful ANSI `SELECT` SQL (`deltaring-plan`)**: `INNER` / `LEFT JOIN` (distinct-PK `SIDE_RCNT`), compile-time causal `AS OF JOIN` (`t_right <= t_left`), `TUMBLE` / `HOP` event-time windows, `ROW_NUMBER() = 1` dedup, watermark-driven State TTL, and one-click `eject` to Safe Rust.
- **Stateless Multi-Column Wasm (`deltaring-wasm`)**: Arrow C ABI v2 (`Int64`, `Float64`, `Decimal128`, `Timestamp`, `Utf8View`, `BinaryView`, mandatory `deltaring_reset_arena`, `< 5 ms` hot-swap, `ffi_guard.rs <= 150L` sole `unsafe` boundary; see [examples/wasm-guest-v2](examples/wasm-guest-v2)).
- **In-Flight Privacy Masking (`C2`)**: Zero-copy deterministic cross-table hardware-accelerated HMAC tokenization (50-table `JOIN` parity), format-preserving masks, JSON path masking, and restart-persistent `NewColumnPolicy` (`allow | mask_default | pause_table`).
- **Generic HTTPS Micro-Batch Callout (`P4`) & Shadow Diff (`C3`)**: 64-row coalesced Keep-Alive HTTPS enrichment (`deltaring-gateway::async_batch`) with hard `SessionBudgetGuard` quota + L0 deterministic cache (`callout_l0.bin`) replayed offline with zero API spend by `deltaring shadow-diff`.

---

## 3. Verification & Release Gate Scripts

```powershell
# Full automated release gate (static <=400L/2-unsafe/DAG/dep-guards, clippy, tests, release-max binaries, T5 benches, T4 endurance, 6 live Docker engines)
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
