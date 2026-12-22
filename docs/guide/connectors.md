# Connectors Overview & Capability Matrix

DeltaRing ships **16 production connectors** out of the box inside a single pure-Rust binary (plus `deltaring-mongo-sidecar` for MongoDB and generic ADBC/IPC sidecar isolation for Oracle/SQL Server).

Every connector page below follows a uniform structure: **Capabilities → Prerequisites → Source Options & YAML → Sink Options & YAML**, with all keys verified directly against `crates/deltaring-connector/src/job/*.rs`.

---

## Capability Matrix

| Category | Connector | `kind` | Source | Sink | Streaming CDC | Sink Delivery Tier | Overwrite Table | Partial Update | Online DDL |
| :--- | :--- | :--- | :---: | :---: | :---: | :--- | :---: | :---: | :---: |
| **Databases** | [PostgreSQL](/connectors/postgres) | `postgres` | Yes | Yes | Logical (`pgoutput`) | `SingleTxnLedger` / `Prepared2Pc` | Batch | Yes | Yes |
| **Databases** | [MySQL & MariaDB](/connectors/mysql) | `mysql` | Yes | Yes | Binlog (GTID) | `SingleTxnLedger` / `Xa2Pc` | Batch | Yes | Yes |
| **Databases** | [MongoDB](/connectors/mongodb) | `mongodb` | Yes | Yes | Change Streams | `IdempotentReplay` | Batch | Yes | Yes |
| **Databases** | [Oracle / SQL Server](/connectors/oracle-mssql) | `oracle` / `mssql` | Yes | Yes | Sidecar / Watermark | `IdempotentReplay` (keyed) | Batch | Yes (keyed) | Yes |
| **Databases** | [Custom Sidecar](/connectors/oracle-mssql#custom-ipc-sidecar-kind-sidecar) | `sidecar` | Yes | Yes | Configurable | `IdempotentReplay` / `AtLeastOnce` | Batch | No | Yes |
| **Lakehouse** | [Apache Iceberg v2](/connectors/iceberg) | `iceberg` | Batch | Yes | No | `AtomicCas` | Batch | No | Yes |
| **Lakehouse** | [Iceberg REST Catalog](/connectors/iceberg-rest) | `iceberg_rest` | Batch | Yes | No | `AtomicCas` | Batch | No | Yes |
| **Lakehouse** | [Object Store Files](/connectors/files) | `files` | Batch | Yes | No | `AtomicCas` (append-only) | No | No | Yes |
| **OLAP / DW** | [ClickHouse](/connectors/clickhouse) | `clickhouse` | Batch | Yes | No | `IdempotentReplay` | Batch | No | Yes |
| **OLAP / DW** | [Apache Doris / StarRocks](/connectors/doris-starrocks) | `doris` / `starrocks` | Batch | Yes | No | `TwoPhase` (Stream Load) | 0-row only | No | Yes |
| **OLAP / DW** | [Google BigQuery](/connectors/bigquery) | `bigquery` | Batch | Yes | No | `IdempotentReplay` (`load_job`) / `AtLeastOnce` (`streaming_insert`) | Batch | No | Yes |
| **OLAP / DW** | [Snowflake](/connectors/snowflake) | `snowflake` | Batch | Yes | No | `IdempotentReplay` | Batch | No | Yes |
| **Streaming** | [Apache Kafka & SR](/connectors/kafka) | `kafka` | Stream | Yes | Native | `Idempotent` / `Transactional` | No | No | Yes |
| **Streaming** | [NATS JetStream](/connectors/nats) | `nats` | Yes | Yes | JetStream Pull | `IdempotentReplay` (`Nats-Msg-Id`) | No | No | Yes |
| **Search** | [Elasticsearch / OpenSearch](/connectors/elasticsearch) | `elasticsearch` / `opensearch` | Batch | Yes | No | `IdempotentReplay` | Batch | Optional | Yes |
| **Cache** | [Redis & Valkey](/connectors/redis) | `redis` | Batch / Stream | Yes | `stream_cdc` (`XREAD`) | `IdempotentReplay` (Hash/JSON) / `AtLeastOnce` (Stream) | No | Hash only | Yes |
| **HTTP** | [HTTP Bulk / Webhook](/connectors/http) | `http` | No | Yes | — | `IdempotentReplay` (w/ `idempotency_header`) / `AtLeastOnce` | No | No | Yes |

---

## Common Sink Options

Every sink connector accepts these shared options:

| Option | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `drop_column_policy` | `string` | `keep_nullable` | How upstream `DROP COLUMN` DDL is handled: `keep_nullable`, `drop_column`, or `fail`. |
| `require_exact_once` | `bool` | `false` | When `true`, preflight rejects any sink advertising `CommitGuarantee::AtLeastOnce` (such as `bigquery` `streaming_insert`, `redis` `stream`, `http` without `idempotency_header`, or keyless `SingleTxnLedger`). |
| `connect_timeout_ms` | `u64` | `5000` | Network connection timeout in milliseconds (`> 0`). |
| `io_timeout_ms` | `u64` | `10000` / `30000` / `60000` | Socket / HTTP read-write timeout in milliseconds (`> 0`). |
| `tls` | `object` | `null` | Unified pure-Rust `rustls` TLS configuration (see [job.yaml Reference](/guide/job-yaml-reference#environment-variables-tls-tls)). |

> **Streaming Overwrite Rule**: `write_mode: overwrite_table` and `overwrite_partition:<value>` are batch-only (`full_snapshot`, `incremental_batch`) and are rejected during preflight on streaming modes (`snapshot_then_cdc`, `cdc_only`). Use `upsert` or `append` for streaming jobs.

---

## Production YAML Templates

Ready-to-use templates for 12 common pairs live in [`examples/jobs/`](https://github.com/kannon007/deltaring/tree/main/examples/jobs) alongside [`.env.example`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/.env.example).
