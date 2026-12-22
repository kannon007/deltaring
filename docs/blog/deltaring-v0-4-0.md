# DeltaRing v0.4.0 Release: 16 Pure-Rust Connectors and Production Upgrades

> **Released**: 2026-12-21 · **Tag**: [`v0.4.0`](https://github.com/kannon007/deltaring/releases/tag/v0.4.0) · **License**: Apache-2.0

**[DeltaRing `v0.4.0`](https://github.com/kannon007/deltaring/releases/tag/v0.4.0)** expands the single-binary Safe Rust sync engine to **16 pure-Rust connectors** with **zero new third-party dependencies** in `Cargo.lock`, alongside major upgrades across cloud database compatibility, Iceberg v2 schema evolution, CDC reliability, and credential security.

---

## 1. New Connectors & Ecosystem Expansion

All new connectors reuse DeltaRing's synchronous pure-Rust transport stack (`rustls` + `ring` TLS, pooled `ureq` HTTPS, synchronous TCP framing, and Apache Arrow `60.2`), keeping the core engine free of `tokio`, `openssl-sys`, `aws-lc-sys`, `rdkafka-sys`, `tonic`, and `arrow-flight`:

- **Cloud Object Storage & Lakehouse**:
  - Unified `s3:` client supporting **AWS S3, Alibaba Cloud OSS, Tencent COS, Cloudflare R2, MinIO, and SeaweedFS**, with virtual-hosted/path-style addressing, IAM credential chains (`static`, `env`, `web_identity`/IRSA, `ecs`, `imdsv2`, `profile`, `anonymous`), and atomic CAS header selection (`If-None-Match` / `x-oss-forbid-overwrite`).
  - **Iceberg REST Catalog** (`kind: iceberg_rest`) for AWS Glue, S3 Tables, Apache Polaris, Lakekeeper, Project Nessie, and Unity Catalog, supporting OAuth2 Client Credentials auto-refresh, AWS SigV4 REST signing, `vended_credentials`, and Iceberg v2 `"overwrite"` snapshot replacement.
  - **Object Store & Local Files** (`kind: files`) reading and writing Parquet (`zstd`/`snappy`/`none`), JSONL, and CSV with Hive `col=val` partitioning.
- **Search, Cache & Event Streaming**:
  - **Elasticsearch / OpenSearch** (`kind: elasticsearch` | `opensearch`) with PIT + `search_after` parallel slices, concurrent `_bulk` NDJSON writes, optional partial updates, `429` retry, and AWS SigV4 (`es` / `aoss`).
  - **Redis / Valkey** (`kind: redis`) pure-Rust RESP2/RESP3 pipelined client with Redis Cluster CRC16 `-MOVED`/`-ASK` routing, Hash/JSON/Stream sinks, and `XREAD` Stream CDC.
  - **Apache Kafka + Schema Registry** (`kind: kafka` + `schema_registry:`) supporting Confluent / Redpanda / Karapace 5-byte wire framing and pure-Rust **Avro**, **Protobuf**, and **JSON Schema** columnar codecs.
  - **NATS JetStream** (`kind: nats`) synchronous Pull consumers and `Nats-Msg-Id` deduplicated publishing.
- **Cloud Data Warehouses & Webhooks**:
  - **Google BigQuery** (`kind: bigquery`) via pure HTTPS REST + RS256 Service Account JWT / GCE metadata, supporting free Parquet/NDJSON `load_job` + atomic staging `MERGE INTO` as well as `streaming_insert`.
  - **Snowflake** (`kind: snowflake`) via SQL REST API v2 + RS256 key-pair JWT, supporting `direct_sql` and `external_s3_stage` (`COPY INTO` + `MERGE INTO`).
  - **HTTP Bulk / Webhook Sink** (`kind: http`) with `json_array`, `ndjson`, and `cdc_json` payloads, `Idempotency-Key`, and `HMAC-SHA256` request signing.

See full option tables and YAML examples in the [Connectors Documentation](/guide/connectors).

---

## 2. Cloud Database Compatibility & Benchmarks

- **Managed PostgreSQL & MySQL**:
  - Added `source.flavor` presets (`rds`, `polardb`, `supabase`, `neon`, `opengauss`) and `startup_options` (e.g., Neon endpoint routing); `deltaring doctor` checks `rds_replication` roles and connection pooler ports automatically.
  - Upgraded MySQL binlog checksum negotiation and GTID handling for **MariaDB 10/11, MySQL 5.7/8.0/8.4, TiDB, OceanBase, and PolarDB**, plus spatial collection types and high-scale `DECIMAL` (`scale > 30`) DDL mapping.
- **Unified Iceberg Implementation**: Consolidated local and S3 Iceberg paths onto `SyncIcebergV2Committer` / `SyncIcebergV2Source`, removing ~1,000 lines of legacy code and centralizing date/decimal formatting in `deltaring-core`.
- **Benchmarks & Templates**: Added standardized `mysql-to-clickhouse` and `pg-to-iceberg-s3` (MinIO/SeaweedFS/S3) tracks to `benchmarks/run_bench.py`, and shipped 6 new production job templates in [`examples/jobs/`](https://github.com/kannon007/deltaring/tree/main/examples/jobs).

---

## 3. Reliability, Protocol & Security Upgrades

- **Atomic CDC `UPDATE` Isolation**: Across `CdcJsonCodec`, MySQL Binlog `UPDATE_ROWS`, and PostgreSQL `pgoutput`, half-corrupt `UPDATE` records now isolate the `(-U, +U)` pair atomically in `dlq_mask`, preventing orphan retractions from deleting live rows.
- **Database & Streaming Protocol Accuracy**:
  - Enforced strict PostgreSQL SCRAM-SHA-256 mutual server authentication, `COPY BINARY` fallback for long-tail extension types, and native `ARRAY[...]` literal generation for `List`/`LargeList` columns.
  - Emitted exact unquoted numeric literals for MySQL `DECIMAL` primary keys to preserve full precision during `DELETE`/`UPDATE`/range predicates.
  - Upgraded Kafka producer handling for lost Produce ACKs (`DUPLICATE_SEQUENCE_NUMBER=46`), open-transaction cleanup on retry, 31-bit KIP-98 sequence wrapping, and IPv6 broker bracketing.
- **Iceberg v2 `field_id` Evolution Integrity**: Online `RenameColumn` and combined `DropColumn + AddColumn` preserve and allocate `PARQUET:field_id` cleanly across reads and compaction without data resurrection.
- **Streaming Safety, Typed DLQ Replay & Credential Redaction**:
  - Preflight rejects `overwrite_table` / `overwrite_partition` on streaming jobs, enforces `require_exact_once: true` against all `AtLeastOnce` sinks, and persists first-split recovery overwrite state across restarts.
  - `deltaring dlq replay` decodes JSON directly into pre-transform Arrow types (preserving temporal columns and `transform.privacy` `hmac_int64` parity).
  - Embedded URI passwords, query tokens, and auth credentials are scrubbed across `doctor`, CLI, sidecar, and `Debug` outputs.
- **Test Coverage**: Expanded the automated suite to **1,055 passing tests** across Linux (`x86_64` / `aarch64`) and Windows CI.

---

## 4. Install or Upgrade to `v0.4.0`

```bash
TAG=v0.4.0
ARCH=$(uname -m)
curl -fL "https://github.com/kannon007/deltaring/releases/download/${TAG}/deltaring-${TAG}-${ARCH}-unknown-linux-gnu.tar.gz" | tar -xz
sudo install -m 0755 "deltaring-${TAG}-${ARCH}-unknown-linux-gnu"/deltaring* /usr/local/bin/

deltaring --version
deltaringd --self-check
```

- [3-Minute Quickstart Guide](/guide/quickstart)
- [16 Connectors Reference](/guide/connectors)
- [Benchmarks & Core Architecture](/blog/deltaring-v0-3-0)
