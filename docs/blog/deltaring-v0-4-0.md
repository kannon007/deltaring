# DeltaRing v0.4.0: 16 Pure-Rust Connectors, Zero New Dependencies, and 1,055 Hardened Tests

> **Published**: 2026-12-21 · **Release**: [`v0.4.0`](https://github.com/kannon007/deltaring/releases/tag/v0.4.0) · **License**: Apache-2.0

In `v0.3.0`, we proved that a single Safe Rust binary built on Apache Arrow (`60.2`) and DBSP Z-set algebra (`+1/-1` row weights) can move 32 tables from PostgreSQL to ClickHouse at **1.50M rows/s** in **325 MiB RSS** and stream MySQL 8.0 Binlog CDC at **904k rows/s** in **14.3 MiB RSS** — without Kafka, Spark, or a JVM.

Today we are releasing **[DeltaRing `v0.4.0`](https://github.com/kannon007/deltaring/releases/tag/v0.4.0)**. This release expands DeltaRing from a focused PG/MySQL-to-Iceberg/ClickHouse engine into a **16-connector pure-Rust data integration engine**, adds **zero new third-party crates** to `Cargo.lock`, and ships after **14 rounds of multi-angle adversarial code auditing** that doubled the automated test suite from 538 to **1,055 passing tests**.

---

## 1. What Is New in `v0.4.0`

### Full 16-Connector Pure-Rust Ecosystem (Zero New Crates)

Every new connector runs over DeltaRing's existing pure-Rust synchronous stack (`rustls` + `ring` TLS, pooled `ureq` HTTPS, synchronous TCP framing, and Apache Arrow `60.2`) — keeping `deltaring-core`, `deltaring-ring`, `deltaring-connector`, and `deltaring-connectors` strictly free of `tokio`, `openssl-sys`, `aws-lc-sys`, `rdkafka-sys`, `tonic`, and `arrow-flight`:

- **Cloud Object Storage & Lakehouse**:
  - Unified `s3:` client supporting **AWS S3, Alibaba Cloud OSS, Tencent COS, Cloudflare R2, MinIO, and SeaweedFS**, with virtual-hosted/path-style addressing, full IAM credential chains (`static`, `env`, `web_identity`/IRSA, `ecs`, `imdsv2`, `profile`, `anonymous`), and atomic CAS header selection (`If-None-Match` / `x-oss-forbid-overwrite`).
  - **Iceberg REST Catalog** (`kind: iceberg_rest`) for AWS Glue, S3 Tables, Apache Polaris, Lakekeeper, Project Nessie, and Unity Catalog, with OAuth2 Client Credentials refresh, AWS SigV4 REST signing, `vended_credentials`, and Iceberg v2 `"overwrite"` snapshot replacement.
  - **Object Store & Local Files** (`kind: files`) reading and writing Parquet (`zstd`/`snappy`/`none`), JSONL, and CSV with Hive `col=val` partitioning.
- **Search, Cache & Event Streaming**:
  - **Elasticsearch / OpenSearch** (`kind: elasticsearch` | `opensearch`) with PIT + `search_after` parallel slices, concurrent `_bulk` NDJSON writes, partial updates, `429` retry, and AWS SigV4 (`es` / `aoss`).
  - **Redis / Valkey** (`kind: redis`) pure-Rust RESP2/RESP3 pipelined client with Redis Cluster CRC16 `-MOVED`/`-ASK` routing, Hash/JSON/Stream sinks, and `XREAD` Stream CDC.
  - **Apache Kafka + Schema Registry** (`kind: kafka` + `schema_registry:`) supporting Confluent / Redpanda / Karapace 5-byte wire framing and pure-Rust **Avro**, **Protobuf**, and **JSON Schema** columnar codecs.
  - **NATS JetStream** (`kind: nats`) synchronous Pull consumers and `Nats-Msg-Id` deduplicated publishing.
- **Cloud Data Warehouses & Webhooks**:
  - **Google BigQuery** (`kind: bigquery`) via pure HTTPS REST + RS256 Service Account JWT / GCE metadata, supporting free Parquet/NDJSON `load_job` + atomic staging `MERGE INTO` as well as `streaming_insert`.
  - **Snowflake** (`kind: snowflake`) via SQL REST API v2 + RS256 key-pair JWT, supporting `direct_sql` and `external_s3_stage` (`COPY INTO` + `MERGE INTO`).
  - **HTTP Bulk / Webhook Sink** (`kind: http`) with `json_array`, `ndjson`, and `cdc_json` payloads, `Idempotency-Key`, and `HMAC-SHA256` request signing.

Browse the new categorized parameter reference in the [Connectors Documentation](/guide/connectors).

---

### Cloud Database Compatibility & Architecture Cleanup

- **Managed PostgreSQL & MySQL**: Native `source.flavor` presets (`rds`, `polardb`, `supabase`, `neon`, `opengauss`) plus `startup_options` (e.g., Neon endpoint routing); MySQL binlog checksum negotiation fixed for **MariaDB 10/11, MySQL 5.7/8.0.0–8.0.25, TiDB, OceanBase, and PolarDB**; `deltaring doctor` checks cloud roles (`rds_replication`), pooler ports, and binlog/GTID constraints automatically.
- **Retired ~1,000 Lines of Legacy Code**: Unified local and S3 Iceberg paths onto `SyncIcebergV2Committer` / `SyncIcebergV2Source`, removed legacy zero-caller traits, and consolidated date/decimal formatting helpers into `deltaring-core`.
- **Reproducible Benchmarks Expanded**: Added `mysql-to-clickhouse` and `pg-to-iceberg-s3` (MinIO/SeaweedFS/S3) tracks into `benchmarks/run_bench.py`, alongside 6 new production templates in [`examples/jobs/`](https://github.com/kannon007/deltaring/tree/main/examples/jobs).

---

## 2. Hardening Every Corner: 14 Rounds of Adversarial Review

Adding 10+ connectors is easy if you only test the happy path. Before tagging `v0.4.0`, we ran **14 iterative audit-fix-verify rounds** across the microkernel, streaming runner, CLI/sidecar, and every single connector. Highlights of what that process caught and eliminated:

1. **Atomic `(-U, +U)` `dlq_mask` isolation across CDC decoders**: Across `CdcJsonCodec`, MySQL binlog `UPDATE_ROWS`, and PostgreSQL `pgoutput` (both columnar fast-path and fallback path), a half-corrupt `UPDATE` where `after` failed parsing previously isolated only the `+1` row while letting the `-1` retraction through — which could delete a live target row. All paths now isolate the `(-U, +U)` pair atomically.
2. **Protocol & security hardening**: Enforced strict PostgreSQL SCRAM-SHA-256 mutual authentication against premature `ReadyForQuery`; prevented MySQL `DECIMAL` primary keys from being quoted as strings (which triggered IEEE-754 `DOUBLE` precision loss on `DELETE`/`UPDATE`); fixed Kafka producer recovery on lost `Produce` ACKs (`DUPLICATE_SEQUENCE_NUMBER=46`) and open-txn leaks on retry; scrubbed embedded URI passwords and query tokens across `doctor`, CLI, sidecar, and `Debug` impls.
3. **Iceberg v2 `field_id` evolution integrity**: Online `RenameColumn` and single-plan `DropColumn + AddColumn` now strictly preserve/allocate Iceberg `field_id`s without resurrecting dropped data or losing historical values across reads and compaction.
4. **Streaming safety & typed DLQ replay**: Preflight rejects `write_mode: overwrite_table` / `overwrite_partition` on streaming jobs, persists first-split overwrite intent across recovery crashes, enforces `require_exact_once: true` against all `AtLeastOnce` sinks, and decodes DLQ replay JSON directly into pre-transform Arrow types (fixing temporal columns and `transform.privacy` `hmac_int64` parity).

Final verification at release time:
- **1,055 passing tests** (`1,051` workspace tests + `4` end-to-end subprocess suites), **0 failures**
- **497 production `.rs` files**, all strictly `<= 400` production lines (`OVER_400_COUNT=0`)
- **10/10 single-feature compilation checks** and **2/2 strict Clippy (`-D warnings`) gates** with **0 warnings**
- **Linux (`x86_64` & `aarch64`), Windows CI, multi-arch GHCR `0.4.0`, and Release builds** all green

---

## 3. Try `v0.4.0` in 3 Minutes

Download the prebuilt Linux `release-max` binaries (`x86_64` or `aarch64`) or pull the multi-arch container image:

```bash
TAG=v0.4.0
ARCH=$(uname -m)
curl -fL "https://github.com/kannon007/deltaring/releases/download/${TAG}/deltaring-${TAG}-${ARCH}-unknown-linux-gnu.tar.gz" | tar -xz
sudo install -m 0755 "deltaring-${TAG}-${ARCH}-unknown-linux-gnu"/deltaring* /usr/local/bin/

deltaring --version
deltaringd --self-check
```

Or run the Docker Compose demos right away:
- [3-Minute Quickstart Guide](/guide/quickstart)
- [All 16 Connectors Reference](/guide/connectors)
- [Benchmarks & Production Trade-Offs](/guide/benchmarks)
