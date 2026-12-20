# Production Connector Setup Guide

This guide covers database prerequisites, permissions, and verified `job.yaml` patterns across DeltaRing's production connector ecosystem.

---

## 1. PostgreSQL 16 -> Apache Iceberg v2 (S3 HTTPS + Auto Compaction)

Template: [examples/jobs/pg_to_iceberg_tls.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_iceberg_tls.yaml)

### PostgreSQL Prerequisites

1. Enable logical WAL decoding in `postgresql.conf` (requires restart):
   ```ini
   wal_level = logical
   max_replication_slots = 8
   max_wal_senders = 8
   ```
2. Create a dedicated least-privilege replication user (no write privileges needed on source tables):
   ```sql
   CREATE ROLE deltaring WITH LOGIN REPLICATION PASSWORD '<strong-password>';
   GRANT USAGE ON SCHEMA public TO deltaring;
   GRANT SELECT ON ALL TABLES IN SCHEMA public TO deltaring;
   ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO deltaring;
   ```
3. Configure `REPLICA IDENTITY FULL`, publication, and slot:
   ```sql
   ALTER TABLE public.orders REPLICA IDENTITY FULL;
   CREATE PUBLICATION orders_pub FOR TABLE public.orders, public.order_items;
   SELECT pg_create_logical_replication_slot('deltaring_orders_slot', 'pgoutput');
   ```
   > Why `REPLICA IDENTITY FULL`? It guarantees `UPDATE`/`DELETE` WAL records carry full before-images and external TOAST columns so DeltaRing emits exact Iceberg v2 Equality Deletes without querying back into Postgres.
   > In production, keep `create_slot: false` (the default) and pre-create the slot explicitly.

### S3, Cloud Storage & Compaction Notes

- Unified `s3:` endpoints work across **AWS S3, Aliyun OSS, Tencent COS, Cloudflare R2, MinIO, and SeaweedFS** via `addressing_style` (`auto` / `path` / `virtual_hosted`), IAM credential chain (`auth_mode: auto | static | env | web_identity | ecs | imdsv2 | profile | anonymous`), and atomic CAS headers (`cas_header_mode: auto | if_none_match | oss_forbid_overwrite`).
- **Cloud PostgreSQL derivatives**: Set `source.flavor` (`auto | postgres | rds | polardb | supabase | neon | opengauss`) and optional `startup_options` (e.g., `endpoint=ep-...` on Neon); `deltaring doctor` checks `rds_replication` grants and connection-pooler ports automatically.
- **Iceberg REST Catalogs**: `kind: iceberg_rest` supports **AWS Glue, S3 Tables, Apache Polaris, Lakekeeper, Project Nessie, and Unity Catalog** via OAuth2 Client Credentials auto-refresh (`auth_mode: oauth2`), AWS SigV4 REST signing (`auth_mode: sigv4`, `sigv4_service: glue | s3tables`), and `vended_credentials: true`.
- **Hive-Partitioned Files (`kind: files`)**: Stream Parquet (`zstd`/`snappy`/`none`), JSONL, or CSV to local FS or S3 with Hive `col=val` `partition_by` + `exclude_partition_cols` on sinks and `infer_hive_partitions` on sources.
- Enable `compact:` in `job.yaml` for automatic small-file & Equality Delete merging, or schedule `deltaring compact job.yaml --target-file-mb 128 --keep-snapshots 5 --gc-orphans` via `cron` / `systemd` timer—no Spark or JVM required.

---

## 2. MySQL 8.0 / PostgreSQL -> ClickHouse 24+

Template: [examples/jobs/mysql_to_clickhouse.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/mysql_to_clickhouse.yaml)

### MySQL 8.0 Prerequisites

1. Enable full row-image binlog + GTID in `my.cnf`:
   ```ini
   server-id = 1
   log-bin = mysql-bin
   binlog_format = ROW
   binlog_row_image = FULL
   gtid_mode = ON
   enforce_gtid_consistency = ON
   ```
2. Grant minimal replication + read permissions:
   ```sql
   CREATE USER 'deltaring'@'%' IDENTIFIED BY '<strong-password>';
   GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'deltaring'@'%';
   FLUSH PRIVILEGES;
   ```
3. Set a unique `source.server_id` per DeltaRing job process and keep `use_gtid: true` so failover re-seek works cleanly across MySQL 8.0 primaries/replicas as well as auto-detected **MariaDB 10/11** (`domain-server-seq` GTID), **TiDB**, **OceanBase**, and **PolarDB MySQL** (run `deltaring doctor` to verify flavor-specific constraints such as `xa_2pc` or proxy routing).

### ClickHouse Engine Selection

DeltaRing automatically runs `CREATE TABLE IF NOT EXISTS` and handles online `ALTER TABLE` evolution via native `FORMAT ArrowStream` HTTP/HTTPS POSTs:

| `sink.engine` | Best For | Query Pattern |
| :--- | :--- | :--- |
| `collapsing_merge_tree` | High-frequency `UPDATE`/`DELETE` CDC without background hash folding (DeltaRing maps Z-set `+1`/`-1` directly to `sign`) | `SELECT ... FROM tbl FINAL` or `SUM(amount * sign)` |
| `versioned_collapsing_merge_tree` | Same as above with monotonic `_version` ordering guarantees | `SELECT ... FROM tbl FINAL` |
| `replacing_merge_tree` | Simple key-based upserts with `_version` + `_is_deleted` logical deletes | `SELECT ... FROM tbl FINAL WHERE _is_deleted = 0` |
| `merge_tree` | Append-only event/log streams (`write_mode: append`) | Direct `SELECT` |

Keep `non_replicated_deduplication_window: 1000` (default) on standalone ClickHouse tables so retry tokens (`insert_deduplication_token`) remain idempotent across restarts.

---

## 3. MySQL 8.0 -> Apache Doris / StarRocks

Template: [examples/jobs/mysql_to_doris.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/mysql_to_doris.yaml)

### Doris / StarRocks Prerequisites

- Grant `SELECT`, `LOAD`, `CREATE`, and `ALTER` privileges on the target database to the sync user.
- Provide `fe_http_addr` (e.g., `https://doris-fe1.internal:8030`) plus `failover_fe_http_addrs` for automatic multi-FE HA failover, and `fe_mysql_port` (`9030`) for live `DESCRIBE` schema reflection and dynamic date partition management.
- DeltaRing maps CDC rows directly to the `__op` Stream Load column using `TwoPhase` (`2PC`) commits—zero JVM, zero Flink cluster, and bounded single-process RAM via `limits.resource_guard.max_rss_bytes` even when multiplexing 200+ MySQL tables over one binlog connection.
- **Sink semantics**: Doris / StarRocks sinks operate in full-row upsert mode (`partial_column_update` is not supported) and reject non-empty `write_mode: overwrite_table` in 2PC (use `upsert` or `append`, or 0-row `overwrite_table` for deferred `TRUNCATE`).
- Configure `partition_by_date` (`granularity: day | month`, `precreate_units`, `retention_units`) to let DeltaRing automatically pre-create and expire date partitions.

---

## 4. Search, Cache & Streaming Ecosystem

- **Elasticsearch / OpenSearch (`kind: elasticsearch` or `kind: opensearch`)**:
  - Pooled `ureq` HTTPS parallel `_bulk` NDJSON sink (`+1` upsert / `-1` delete, deterministic `_id` via `id_columns`, `429` partial retry, `partial_update`, `refresh: false | wait_for | true`) and PIT/`search_after` sliced batch source (`watermark_field`, `slices`). Supports `auth_mode: none | basic | api_key | bearer | sigv4` (`es` / `aoss`).
  - Template: [examples/jobs/pg_to_elasticsearch.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_elasticsearch.yaml)
- **Redis / Valkey (`kind: redis`)**:
  - Pure Safe Rust synchronous RESP2/RESP3 pipelined TCP + `rustls` client (zero `tokio`) with Redis Cluster CRC16 `-MOVED`/`-ASK` routing.
  - Sink supports `data_type: hash | json_string | stream`, templated keys (`key_template: "orders:{order_id}"`), `-1` -> `DEL`, and optional `ttl_seconds` (rejects `write_mode: overwrite_table`; use `append` or `upsert`); Source supports `mode: scan_hash | scan_json` snapshots and `mode: stream_cdc` (`XREAD` with cursor checkpoints).
  - Template: [examples/jobs/pg_to_redis.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_redis.yaml)
- **Kafka Schema Registry (`kind: kafka` + `schema_registry:`)**:
  - Native Confluent / Redpanda / Karapace 5-byte wire header (`0x00 + 4B schema_id`) with cached synchronous HTTPS Schema Registry client and pure-Rust **Avro**, **Protobuf**, and **JSON Schema** columnar codecs (`format: { type: schema_registry, schema_type: auto | avro | protobuf | json_schema }`).
  - Template: [examples/jobs/kafka_sr_to_http.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/kafka_sr_to_http.yaml)
- **NATS JetStream (`kind: nats`)**:
  - Pure-Rust synchronous TCP + `rustls` JetStream Pull Source (`stream`, `subject`, `durable_consumer`, `ack_wait_ms`) and `Nats-Msg-Id`-deduplicated Sink.
  - Template: [examples/jobs/nats_to_iceberg_rest.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/nats_to_iceberg_rest.yaml)

---

## 5. Cloud Data Warehouses & HTTP Bulk Sink (Pure HTTPS/REST, Zero gRPC)

- **Google BigQuery (`kind: bigquery`)**:
  - Native RS256 Service Account JWT (`credentials_path` / `credentials_json`), `gce_metadata`, or `bearer_token` auth over `ureq` HTTPS (zero gRPC).
  - Sink uses free multipart/resumable **Parquet or NDJSON Load Jobs** (`write_strategy: load_job`, `jobId` dedup + atomic staging-table `MERGE INTO` for upserts/deletes) or `write_strategy: streaming_insert` (append-only; `upsert`/deletes require `load_job`); Source supports parallel `tabledata.list` and `watermark_column` query pagination (`watermark_column` is required for `read_mode: incremental_batch`).
  - Template: [examples/jobs/pg_to_bigquery.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_bigquery.yaml)
- **Snowflake (`kind: snowflake`)**:
  - Key-Pair RS256 JWT (`private_key_path` / `private_key_pem`) over Snowflake SQL REST API v2 (`requestId` dedup + `202` async polling). `account` is strictly validated (`[A-Za-z0-9._-]+`, normalized to TLS-safe hostnames), and `external_stage` (plus any `/prefix` subpath) is validated against invalid identifiers or path traversal (`..`).
  - Sink supports `load_mode: direct_sql` and high-throughput `load_mode: external_s3_stage` (streams Parquet to `s3:` + atomic `COPY INTO` / `MERGE INTO`); Source supports `watermark_column` batch splits (`watermark_column` is required for `read_mode: incremental_batch`).
  - Template: [examples/jobs/pg_to_snowflake.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_snowflake.yaml)
- **Generic REST / Webhook Bulk Sink (`kind: http`)**:
  - Parallel pooled HTTPS sink supporting `body_format: json_array | ndjson | cdc_json`, `auth_mode: none | basic | bearer | api_key | hmac_sha256` (`X-DeltaRing-Signature`), `Idempotency-Key` headers, and configurable retry status codes (`retry_statuses`). Rejects `write_mode: overwrite_table` / `overwrite_partition:<value>` (use `append`, or `upsert` with `body_format: cdc_json`), and unconditionally rejects `https -> http` redirect downgrades.
  - Template: [examples/jobs/kafka_sr_to_http.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/kafka_sr_to_http.yaml)

---

## 6. All 12 Curated Production Templates

- **PostgreSQL 16 (TLS) -> Apache Iceberg v2 (S3 + Auto Compact)**: [pg_to_iceberg_tls.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_iceberg_tls.yaml)
- **MySQL 8.0 (GTID + TLS) -> ClickHouse 24 (`CollapsingMergeTree`)**: [mysql_to_clickhouse.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/mysql_to_clickhouse.yaml)
- **MySQL 8.0 -> Apache Doris (2PC + Auto Date Partitions)**: [mysql_to_doris.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/mysql_to_doris.yaml)
- **Kafka (TLS + SCRAM-SHA-256) -> PostgreSQL 2PC + `C2` Privacy Masking**: [kafka_to_postgres.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/kafka_to_postgres.yaml)
- **MongoDB 7 (Official Driver Sidecar + TLS) -> Iceberg v2**: [mongo_to_iceberg.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/mongo_to_iceberg.yaml)
- **PostgreSQL -> PostgreSQL (SQL + HTTPS Callout + `C1` Reconcile)**: [pg_reconcile_and_shadow.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_reconcile_and_shadow.yaml)
- **PostgreSQL -> Elasticsearch / OpenSearch (TLS + API Key Bulk)**: [pg_to_elasticsearch.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_elasticsearch.yaml)
- **PostgreSQL -> Redis / Valkey (TLS + Pipelined Hash + TTL)**: [pg_to_redis.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_redis.yaml)
- **PostgreSQL -> Google BigQuery (Parquet Load / `MERGE`)**: [pg_to_bigquery.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_bigquery.yaml)
- **PostgreSQL -> Snowflake (`external_s3_stage` Parquet `COPY INTO` + RS256 JWT)**: [pg_to_snowflake.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_snowflake.yaml)
- **Kafka (Schema Registry Avro/Protobuf/JSON) -> HTTP / Webhook HMAC Bulk**: [kafka_sr_to_http.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/kafka_sr_to_http.yaml)
- **NATS JetStream -> Iceberg REST Catalog (OAuth2 + `vended_credentials`)**: [nats_to_iceberg_rest.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/nats_to_iceberg_rest.yaml)
- **Oracle / SQL Server (ADBC + IPC Sidecar)**: Configure `kind: oracle` / `kind: mssql` with isolated `sidecar_limits`; see [docs/SIDECAR_PROTOCOL.md](https://github.com/kannon007/deltaring/blob/main/docs/SIDECAR_PROTOCOL.md).
