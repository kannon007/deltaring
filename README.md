# DeltaRing

**English** | [简体中文](README.zh-CN.md)

[![CI](https://github.com/kannon007/deltaring/actions/workflows/ci.yml/badge.svg)](https://github.com/kannon007/deltaring/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/kannon007/deltaring)](https://github.com/kannon007/deltaring/releases)
[![Docs](https://img.shields.io/badge/docs-GitHub%20Pages-0ea5e9.svg)](https://kannon007.github.io/deltaring/)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-1.95%2B-orange.svg)](rust-toolchain.toml)

**Stream PostgreSQL & MySQL CDC directly to Apache Iceberg v2, ClickHouse, and Apache Doris / StarRocks — in a single Safe Rust binary. No Kafka. No Spark. No JVM.**

DeltaRing is a zero-serialization, streaming + batch incremental sync and stateful compute engine built on **Safe Rust**, **Apache Arrow (`60.2`)**, and **DBSP $\mathbb{Z}$-set algebra** — shipping **16 pure-Rust connectors** in one OS process.

---

## Reproducible Benchmarks (`10M` Rows + `500k` Live CDC)

![DeltaRing vs Debezium and Kafka End-to-End Benchmark Comparison](docs/public/images/benchmark-comparison.svg)

> Measured on an isolated **8-vCPU `AMD EPYC 9754` / `30.5 GiB` RAM Linux VM** (`Ubuntu 24.04`, Docker `29.10`, portable `TARGET_CPU=none` build) with each component in its own container, verified for exact SQL `COUNT(*)` and `SUM(amount)` parity. Baseline allocated generous JVM heaps (`Kafka -Xmx2g`, `Connect -Xmx4g`, `tasks.max=4`). Reproduce on any Linux host: `python3 benchmarks/run_bench.py --preset prod --tracks all` — see [full breakdown & multi-host trade-offs](#end-to-end-cloud-benchmarks-10m-rows--500k-live-cdc) and [benchmarks/README.md](benchmarks/README.md).

---

## Why DeltaRing?

![Multi-JVM CDC Pipeline vs DeltaRing Single Binary Architecture](docs/public/images/architecture-comparison.svg)

- **Single Binary, Multi-Core Multi-Table Speed**: One declarative `job.yaml` runs one OS process (`deltaring run job.yaml`)—no idle multi-tenant cluster, no JVM heap tuning, and no Kafka/Flink stack to babysit. Batch jobs exit `0` with a JSON ledger summary; streaming jobs multiplex `200+` tables over one replication connection with table-level parallel prepare + atomic Group-Commit (`5.00x` CPU / `6.13x` disk speedup on 8 workers).
- **JVM-Free Apache Iceberg v2 + Parallel Encoding & Compaction**: Writes multi-partition Parquet data (`4.13x` CPU / `3.13x` disk wide-table speedup) and Equality Deletes straight to local storage or S3 HTTPS (atomic `If-None-Match` CAS), and compacts small files & deletes with `deltaring compact`—no Spark cluster required.
- **Zero-HashMap OLAP & Bit-Exact Determinism**: Maps DBSP Z-set `+1 / -1` streams directly to ClickHouse `CollapsingMergeTree` (`ArrowStream`) and Doris / StarRocks `__op` 2PC Stream Load. Identical pipelines at `batch=64` (streaming) and `batch=16,384` (batch) produce bit-identical bytes.
- **Self-Healing Checkpoints & 600-Run DST Verified**: Dual-write checkpoints (`state.checkpoint_mirror`) to a local secondary disk or S3 with automatic read-repair on corruption/wipe; verified by 200-seed deterministic simulation testing (600 crash/corruption/dropped-ACK fault runs with 100% row-level oracle parity). Per-row dirty data isolates via 1-bit `dlq_mask`, every epoch verifies the 5-term Iron Ledger, and all connectors speak pure-Rust `rustls` TLS 1.2/1.3 & mTLS.

---

## Quickstart (3 Minutes)

### 1. Install Prebuilt Binary or Container Image

```bash
# Linux x86_64 or aarch64 prebuilt binary (glibc 2.36+, includes deltaring / deltaringd / deltaring-mongo-sidecar)
TAG=v0.4.2
ARCH=$(uname -m)
curl -fL "https://github.com/kannon007/deltaring/releases/download/${TAG}/deltaring-${TAG}-${ARCH}-unknown-linux-gnu.tar.gz" | tar -xz

# Or pull the multi-arch GHCR container image (linux/amd64 + linux/arm64)
docker pull ghcr.io/kannon007/deltaring:latest
```

### 2. Run a Live Local CDC Demo (Docker Compose)

**PostgreSQL 16 -> Apache Iceberg v2 (Zero JVM):**

```bash
cd examples/quickstart/pg-to-iceberg
docker compose up -d

# Mutate rows in Postgres and watch live Iceberg v2 CDC + compaction
docker compose exec postgres psql -U postgres -d postgres -c \
  "INSERT INTO public.orders (order_id, symbol, amount, status) VALUES (4, 'AVAX-USD', 310.0, 'filled');"
docker compose exec deltaring deltaring status /etc/deltaring/job.yaml --json
docker compose exec deltaring deltaring compact /etc/deltaring/job.yaml --dry-run --json
```

**PostgreSQL 16 -> ClickHouse 24 (`CollapsingMergeTree`):**

```bash
cd examples/quickstart/pg-to-clickhouse
docker compose up -d

docker compose exec clickhouse clickhouse-client --database analytics \
  --query "SELECT order_id, symbol, amount, status FROM orders FINAL ORDER BY order_id"
docker compose exec deltaring deltaring reconcile /etc/deltaring/job.yaml --format json
```

See the full walkthrough in [docs/guide/quickstart.md](docs/guide/quickstart.md) or the [online docs](https://kannon007.github.io/deltaring/guide/quickstart).

---

## Supported Sources, Sinks & Extensions

All database, broker, lakehouse, webhook, and HTTP callout endpoints support unified native **`rustls` (`ring` backend) TLS 1.2/1.3 & mTLS**, pooled Keep-Alive sync HTTP/HTTPS (`ureq`), and `${ENV:...}` credential redaction.

| Engine / Protocol | Source Capabilities | Sink & Commit Guarantee | Integration |
| :--- | :--- | :--- | :--- |
| **PostgreSQL 12–16+ & Cloud PG** | TLS `SSLRequest` + `SCRAM-SHA-256`/`MD5`, RDS/PolarDB/Supabase/Neon/openGauss flavor & `startup_options`, `pg_stats`/keyless splits, `COPY BINARY/TEXT`, `pgoutput` v1/v2 binary OID allowlist, TOAST cache, `BufferedCdcStream` | Micro-batch SQL & `COPY (FORMAT BINARY)` staging (`SingleTxnLedger` / `Prepared2Pc`), long-tail casts, orphan `UNLOGGED` GC | Native Safe Rust |
| **MySQL 5.6–8.4 / MariaDB / Cloud MySQL** | TLS `CLIENT_SSL` + `caching_sha2_password`, capability-negotiated MySQL 5.6+ (no version penalty on 8.0+), auto-detected MariaDB 10/11 GTID / TiDB / OceanBase / PolarDB, `O(1)` range splits, direct binary-to-Arrow Binlog Row v2 / GTID / Zstd, `BufferedCdcStream` | `ON DUPLICATE KEY UPDATE`, partial updates, safe online DDL (`SingleTxnLedger` / `Xa2Pc`) | Native Safe Rust |
| **Apache Iceberg v2, REST & Hive Files** | Local FS & unified S3/OSS/COS/R2/MinIO (IAM/IMDSv2/IRSA, path/virtual-hosted), Iceberg REST (OAuth2/SigV4/vended creds: Glue, S3 Tables, Polaris, Lakekeeper, Nessie, Unity), hidden partitions, MoR reads, Hive Parquet/JSONL/CSV | 4-way streaming Parquet + Equality Delete uploads, `AtomicCas` (`If-None-Match` / OSS forbid-overwrite), `deltaring compact`, Hive-partitioned `files` sink | Native Safe Rust |
| **ClickHouse 22.8–24+** | Pooled HTTPS keyset-split `ClickHouseSource` (`FORMAT ArrowStream`), C1 `reconcile`-compatible | 4-way parallel `ArrowStream` POST; direct Z-set `+1/-1` -> `CollapsingMergeTree` / `VersionedCollapsingMergeTree`, `ReplacingMergeTree`, `insert_deduplication_token` | Native Safe Rust |
| **Apache Doris / StarRocks** | Parallel split `OlapSource` (TLS) | Multi-FE HA failover, live `DESCRIBE` reflection, automatic dynamic date partitions, zero-HashMap `__op` pooled HTTP/HTTPS `TwoPhase` Stream Load | Native Safe Rust |
| **Apache Kafka 3.9+ & Schema Registry** | Pure-Rust wire + TLS (zero `rdkafka`), `SASL/PLAIN` & `SCRAM-SHA-256`, `None/Snappy/LZ4/Zstd`, `READ_COMMITTED`, 5 codecs + Confluent/Redpanda/Karapace Schema Registry (pure-Rust Avro / Protobuf / JSON Schema) | Idempotent & transactional `Produce` (`IdempotentReplay` + `InFlightEpochFence`) with Schema Registry encoding | Native Safe Rust |
| **Elasticsearch / OpenSearch** | PIT / `search_after` sliced HTTPS source (`watermark_field`, Basic / API Key / Bearer / SigV4 `es`/`aoss`) | Parallel pooled HTTPS `_bulk` NDJSON sink (deterministic `_id`, `+1`/`-1` upsert/delete, `429` partial retry) | Native Safe Rust |
| **Redis / Valkey** | Sync pipelined RESP2/RESP3 TCP+`rustls` + Cluster CRC16 (`SCAN` snapshot + Redis Streams `XREAD` CDC) | Pipelined `HASH` / `JSON` string / `XADD` Stream sink (`-1` -> `DEL`, key templates, optional TTL) | Native Safe Rust |
| **NATS JetStream** | Sync TCP+`rustls` JetStream Pull Source (`durable_consumer`, `ack_wait_ms`, columnar codecs) | `Nats-Msg-Id`-deduplicated JetStream publish sink | Native Safe Rust |
| **Google BigQuery** | Pure-HTTPS REST (`tabledata.list` parallel offset & `watermark_column` query pagination; RS256 SA JWT / GCE / Bearer; zero gRPC) | Free multipart/resumable Parquet & NDJSON Load Jobs (`jobId` dedup + staging `MERGE INTO`) or `streaming_insert` (append-only) | Native Safe Rust |
| **Snowflake** | Pure-HTTPS SQL REST API v2 (`watermark_column` splits; Key-Pair RS256 JWT; zero gRPC) | `direct_sql` or high-throughput `external_s3_stage` Parquet `COPY INTO` / `MERGE INTO` (`requestId` dedup) | Native Safe Rust |
| **HTTP / Webhook Bulk** | — | Parallel pooled HTTPS `POST`/`PUT` (`json_array` / `ndjson` / `cdc_json`, Basic / Bearer / API Key / `HMAC-SHA256`, `Idempotency-Key`, retries) | Native Safe Rust |
| **MongoDB 7** | Isolated `deltaring-mongo-sidecar` using official `mongodb = "=3.6.0"` + `bson 3.1` (TLS, `SCRAM-SHA-256`, Canonical ExtJSON v2 & `Decimal128`, `--doctor`), mixed `_id` splits, Change Streams `resumeAfter` | Idempotent ordered `bulkWrite` + `InFlightEpochFence` | Isolated IPC Sidecar |
| **Oracle / SQL Server** | `AdbcDialectSource` (`SubprocessSidecar` isolation), Oracle `AS OF SCN`/`ROWID`, MSSQL `SNAPSHOT`/`MIN_ACTIVE_ROWVERSION()-1`, chunked LOB + 1-bit DLQ, CDC sidecar framing | Dialect `MERGE INTO` / `DELETE` / staging (`AdbcDialectSink`) | ADBC + IPC Sidecar |

### Built-In Compute, Compliance & Day-2 Ops

- **Stateful ANSI `SELECT` SQL**: `INNER`/`LEFT JOIN`, causal `AS OF JOIN` (`t_right <= t_left`), `TUMBLE`/`HOP` event-time windows, `ROW_NUMBER() = 1` dedup, watermark State TTL, and `deltaring eject` to standalone Safe Rust.
- **Stateless Multi-Column Wasm v2**: Zero-copy Arrow C ABI v2 plugins with `< 5 ms` `SIGHUP` hot-swap (see [examples/wasm-guest-v2](examples/wasm-guest-v2)).
- **In-Flight Privacy Masking (`C2`)**: Deterministic cross-table HMAC tokenization (preserving `JOIN` parity), format-preserving masks, JSON path masking, and `NewColumnPolicy` (`allow | mask_default | pause_table`).
- **HTTPS Micro-Batch Callout (`P4`) & Shadow Diff (`C3`)**: 64-row coalesced Keep-Alive HTTPS enrichment with hard session quotas + offline L0 replay cache for zero-write, zero-API-spend `deltaring shadow-diff`.

---

## Core CLI Commands

```bash
deltaring doctor job.yaml                          # Preflight TLS, DB permissions, slots, PKs & disk headroom
deltaring dry-run job.yaml --limit 20              # Sample source + transforms with zero sink/checkpoint writes
deltaring run job.yaml                             # Run batch (exits 0) or streaming CDC (foreground for systemd/Docker)
deltaring diff v1.yaml v2.yaml                     # Check config & state snapshot compatibility before rollout
deltaring status job.yaml --json                   # Live lag & 5-term Iron Ledger from atomic status.json
deltaring dlq list job.yaml --limit 50             # Inspect rolling Zstd Parquet Dead-Letter Queue
deltaring dlq replay --job job.yaml --table t      # Replay fixed DLQ rows
deltaring recover-table job.yaml --table public.t  # Recover one Quarantined table without rescanning healthy ones
deltaring reconcile job.yaml --format json --repair # 65,536-VNode fingerprint verification & single-bucket hot-repair
deltaring compact job.yaml --target-file-mb 128 --keep-snapshots 5 --gc-orphans
deltaring shadow-diff --baseline v1.yaml --candidate v2.yaml --fail-on-diff
```

Production YAML templates (12): [pg_to_iceberg_tls.yaml](examples/jobs/pg_to_iceberg_tls.yaml) · [mysql_to_clickhouse.yaml](examples/jobs/mysql_to_clickhouse.yaml) · [mysql_to_doris.yaml](examples/jobs/mysql_to_doris.yaml) · [kafka_to_postgres.yaml](examples/jobs/kafka_to_postgres.yaml) · [mongo_to_iceberg.yaml](examples/jobs/mongo_to_iceberg.yaml) · [pg_reconcile_and_shadow.yaml](examples/jobs/pg_reconcile_and_shadow.yaml) · [pg_to_elasticsearch.yaml](examples/jobs/pg_to_elasticsearch.yaml) · [pg_to_redis.yaml](examples/jobs/pg_to_redis.yaml) · [pg_to_bigquery.yaml](examples/jobs/pg_to_bigquery.yaml) · [pg_to_snowflake.yaml](examples/jobs/pg_to_snowflake.yaml) · [kafka_sr_to_http.yaml](examples/jobs/kafka_sr_to_http.yaml) · [nats_to_iceberg_rest.yaml](examples/jobs/nats_to_iceberg_rest.yaml).

---

## End-to-End Cloud Benchmarks (`10M` Rows + `500k` Live CDC)

Measured on an isolated **8-vCPU `AMD EPYC 9754` / `30.5 GiB` RAM Linux VM** (`Ubuntu 24.04.5`, Linux `6.8.0-149`, Docker `29.10.2`, DeltaRing commit `ff05e76`, portable `TARGET_CPU=none` `release-max` build with `jemalloc`) running **PostgreSQL 16 (`REPLICA IDENTITY FULL`)** and **MySQL 8.0 (GTID Binlog)** with `10,000,000` snapshot rows + `500,000` mixed `INSERT`/`UPDATE`/`DELETE` live CDC mutations, verified for exact `COUNT(*)` and `SUM(amount)` parity. Full methodology and one-command reproducer: [benchmarks/README.md](benchmarks/README.md).

| Track (`prod`: `10M` Snapshot + `500k` Live CDC) | Containers | Cold Start | Snapshot Throughput | CDC Tail Catch-Up | Peak Sync RSS | Avg Sync RSS | Exact Parity |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **DeltaRing: PG -> Iceberg v2 (32 tables)** | `1` | `2.88 s` | **`1,892,251 rows/s`** (`5.29 s`, `252.1 MiB/s`) | **`1,638.3 ms`** (`109.8k/s`) | **`400.5 MiB`** | `258.0 MiB` | ✅ PASS (`compact 4.66 s`) |
| **DeltaRing: PG -> ClickHouse (32 tables)** | `1` | `2.84 s` | **`1,679,256 rows/s`** (`5.96 s`, `223.7 MiB/s`) | **`1,995.5 ms`** (`104.2k/s`) | **`604.3 MiB`** | `328.0 MiB` | ✅ PASS (`reconcile 3.07 s`) |
| **Debezium 3.7 + Kafka 3.9 + CH 1.7 (32 tables, `tasks.max=4`)** | `2` | `15.67 s` | `51,762 rows/s` (`193.19 s`) | `8,160.9 ms` (`41.3k/s`) | `5,253.5 MiB` | `3,790.2 MiB` | ✅ PASS |
| **DeltaRing: PG -> Iceberg v2 (1 table)** | `1` | `4.18 s` | **`872,925 rows/s`** (`11.46 s`, `123.7 MiB/s`) | **`2,836.2 ms`** (`107.1k/s`) | **`414.6 MiB`** | `272.9 MiB` | ✅ PASS (`compact 4.63 s`) |
| **DeltaRing: PG -> ClickHouse (1 table)** | `1` | **`0.67 s`** | **`789,260 rows/s`** (`12.67 s`, `111.8 MiB/s`) | **`2,761.8 ms`** (`109.4k/s`) | `1,406.0 MiB`* | **`309.9 MiB`** | ✅ PASS (`reconcile 6.57 s`) |
| **DeltaRing: MySQL 8.0 -> ClickHouse (1 table)** | `1` | **`0.26 s`** | **`737,990 rows/s`** (`13.55 s`, `352.7 MiB/s`) | **`122.4 ms`** (`93.8k/s`) | `1,406.0 MiB`* | **`307.3 MiB`** | ✅ PASS (`reconcile 2.98 s`) |
| **DeltaRing: PG -> Iceberg S3 (1 table, SeaweedFS)** | `1` | **`0.67 s`** | **`707,164 rows/s`** (`14.14 s`, `100.2 MiB/s`) | **`3,118.4 ms`** (`100.5k/s`) | **`383.0 MiB`** | `215.5 MiB` | ✅ PASS (`compact 6.73 s`) |
| **Debezium 3.7 + Kafka 3.9 + CH 1.7 (1 table)** | `2` | `12.73 s` | `57,679 rows/s` (`173.38 s`) | `8,665.2 ms` (`45.3k/s`) | `5,424.1 MiB` | `4,583.6 MiB` | ✅ PASS |

<sub>Head-to-head on ClickHouse (`ff05e76`, same-host run): on 32 tables, DeltaRing delivers **`32.4x` higher snapshot throughput**, catches up live CDC **`4.1x` faster**, and uses **`8.7x` less peak RAM** (`604.3` vs `5,253.5 MiB`); 65,536-VNode `reconcile` dropped from `46.09 s` (`v0.4.1`) to **`3.07 s` (`15.0x` faster)**. On 1 table, DeltaRing is **`13.7x` faster** with **`3.1x` faster CDC** (`reconcile` `70.70 s -> 6.57 s`, `10.8x` faster).<br/>**`*` Honest memory disclosure**: On 1-table `10M` ClickHouse and MySQL tracks, average RSS stays **`307–310 MiB`**, while a single transient `500 ms` `docker stats` spike reached `1,405.95 MiB` (still `3.9x` lower peak / `14.8x` lower avg than Debezium+Kafka).<br/>**MySQL 8.0 -> ClickHouse 24** (`medium`: `1M` snapshot + `100k` mixed Binlog CDC): **`671,565 rows/s`** (`1.49 s`, **`3.0x`** faster than `v0.4.1`'s `224,293 rows/s`), CDC **`124.1 ms`**, peak RSS **`81.37 MiB`**, reconcile **`0.64 s`** (`8.3x` faster than `5.29 s`).<br/>**Safety & lean codebase (`ff05e76`)**: `154,055` prod lines across `570` files (all `<= 400` prod lines), **`1` isolated `unsafe` block total** (`crates/deltaring-state/src/prefetch.rs`, `48` lines; `deltaring-wasm` is `#![forbid(unsafe_code)]`).</sub>

### Microkernel, Parallel Scaling & DST Gates

| Benchmark / Verification Gate | Measured Result | Notes |
| :--- | :--- | :--- |
| **Cross-thread SPSC ring latency** (`rtrb`, `batch=64`) | **`P50 = 4.10 µs`** · **`P99 = 4.70–5.30 µs`** | Target `< 2,000 µs` |
| **1M-key stateful operator throughput** (`1,048,576` keys) | **`5.73 M rows/s`** median (**`6.17 M/s`** peak) | Single-core SoA + zero SerDe |
| **32-group `VNode` CoW snapshot freeze** (`1M` keys) | **`5.3–6.7 µs`** freeze · **`2.73%`** page copy | Strict `Read-Your-Writes` |
| **Multi-table parallel + Group-Commit** (8 workers vs 1T) | **`5.00x`** CPU (200 tables) · **`6.13x`** Disk (64 tables) | Scoped sync thread pool + 2-fsync Group-Commit ([ledger](docs/S0_PROFILING_LEDGER.md)) |
| **Wide-table 8-partition Iceberg encode** (8 workers vs 1T) | **`4.13x`** CPU · **`3.13x`** Disk | Zero-alloc partition grouping + parallel Parquet encode |
| **Stream vs Batch determinism** (`batch=64` vs `16,384`) | **`100%` bit-exact** (`0x9486fd006a4258e9`) | Across dirty rows, retractions, DDL |
| **Deterministic Simulation Testing (DST)** (`DELTARING_DST_SEEDS=200`) | **`4/4` PASS** across **600 fault runs** (`92.23s`) | Crash-restart, disk bitflips/wipes, 2PC/CAS dropped ACKs (`0.42s` single-seed repro) |
| **Connector hot paths & 200-table VOQ** | Splice **`870 M/s`** · `__op` **`296 M/s`** · VOQ-200 **`141 M/s`** · PG decode **`8.50 M/s`** · C2 HMAC **`8.83 M/s`** | Zero-copy Arrow `StringView` / `BinaryView` |
| **Endurance stability** (`T4 --release`, 322 epochs) | **`RSS 11.49 -> 12.47 MiB`** · `0` ledger errors | 200-table VOQ + Ring + GC + Sidecar + Callout |

---

## Documentation & Contributing

### User Guides ([Online Docs](https://kannon007.github.io/deltaring/))
- [Quickstart & Installation](docs/guide/quickstart.md)
- [`job.yaml` Configuration Reference](docs/guide/job-yaml-reference.md)
- [Production Connector Setup (DBs / Lakehouse / Search / Cache / Cloud DW)](docs/guide/connectors.md)
- [Operations, `systemd` & Troubleshooting](docs/guide/operations.md)

### Architecture & Contributor Docs
- [Contributing Guide](CONTRIBUTING.md) · [Changelog](CHANGELOG.md) · [Contributor Invariants](AGENTS.md)
- [Workspace Layout & Dependency DAG](docs/architecture/DIRECTORY_DESIGN.md) · [Connector Architecture](docs/architecture/CONNECTOR_ARCHITECTURE.md) · [Requirements & Roadmap](docs/REQUIREMENTS_AND_ROADMAP.md)
- [Sidecar IPC Protocol (`DIPC` v1)](docs/SIDECAR_PROTOCOL.md) · [Real Integration Test Plan](docs/REAL_INTEGRATION_TEST_PLAN.md)

```bash
# Build & verify from source (Rust 1.95+)
cargo test --workspace --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo build --profile release-max -p deltaring-cli -p deltaringd -p deltaring-mongo-sidecar
```

**License**: [Apache License, Version 2.0](LICENSE)
