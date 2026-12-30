# Changelog

All notable changes to DeltaRing are documented in this file.

## [0.4.2] - 2026-12-30

### Performance (8-vCPU `AMD EPYC 9754`, `TARGET_CPU=none` `release-max` + `jemalloc`, exact SQL parity)
- **PG -> Iceberg v2 (32 tables, 10M + 500k CDC)**: `1,892,251 rows/s` (`5.29 s`, `+36.6%` vs `v0.4.1`), CDC `1,638.3 ms`, peak RSS `400.5 MiB` (avg `258.0 MiB`), compaction `4.66 s`.
- **PG -> ClickHouse (32 tables, 10M + 500k CDC)**: `1,679,256 rows/s` (`5.96 s`, `32.4x` Debezium+Kafka `51,762 rows/s`), CDC `1,995.5 ms` (`4.1x` faster), peak RSS `604.3 MiB` (`8.7x` lower than `5,253.5 MiB`), 65,536-VNode `reconcile` `3.07 s` (`15.0x` faster than `46.09 s`).
- **PG -> Iceberg v2 (1 table, 10M)**: `872,925 rows/s` (`+32.9%`); **PG -> Iceberg S3 (SeaweedFS, 1 table, 10M)**: `707,164 rows/s` (`+33.8%`).
- **MySQL 8.0 -> ClickHouse**: `671,565 rows/s` (`1.49 s`, `3.0x` vs `v0.4.1`, `81.37 MiB` peak RSS, reconcile `0.64 s` / `8.3x`) on `medium` (1M + 100k); `737,990 rows/s` (`13.55 s`, CDC `122.4 ms`, reconcile `2.98 s`) on `prod` (10M + 500k).
- **Memory disclosure**: On 1-table `10M` ClickHouse and MySQL tracks, average RSS stays `307–310 MiB` with one transient `500 ms` `docker stats` spike to `1,405.95 MiB`.

### Added — Legacy Database Compatibility (Capability-Negotiated, Zero Penalty on Modern Engines)
- Added version-probed compatibility for **PostgreSQL 12+**, **MySQL 5.6+**, and **ClickHouse 22.8+**, validated against live containers.

### Changed & Fixed — Codebase Hardening & Conciseness Refactor
- Reduced true production code by `-3,793` lines (`154,055` prod LOC across `570` files, all `<= 400` prod lines; hardened `Count-ProdLines` and EOF `#[cfg(test)]` gates).
- Replaced hand-rolled gzip, CLI parser, and XML parser with pure-Rust `flate2` (`rust_backend`), `clap` v4, and `roxmltree`; gated `InMemoryMongoBackend` behind `test-utils`; dropped `datafusion-physical-expr`.
- Enabled `#![forbid(unsafe_code)]` on `deltaring-wasm`, leaving **1 single isolated `unsafe` block** across the entire workspace (`crates/deltaring-state/src/prefetch.rs`, 48 lines).
- Hardened identifier quoting (`quote_pg_ident`), JSONL streaming parse path, NATS/Kafka wire and batch edge cases, MySQL XA binlog handling, and IPv6 zone SSRF redirect guards.

## [0.4.1] - 2026-12-22

### Fixed & Changed
- Fixed PostgreSQL snapshot/CDC boundary handling, Redis `stream_cdc` primary key default, and Iceberg REST `-1` snapshot ID sentinel handling.
- Restructured bilingual documentation and benchmark site (`docs/`).

## [0.4.0] - 2026-12-21

### Added — Connector Ecosystem Expansion (Zero New Third-Party Crates)
- **Unified Cloud Object Storage & Iceberg REST Catalog**:
  - Added unified `S3EndpointSpec` across AWS S3, Aliyun OSS, Tencent COS, Cloudflare R2, MinIO, and SeaweedFS with `addressing_style` (`auto | path | virtual_hosted`), full IAM credential chain (`static | env | web_identity | ecs | imdsv2 | profile | anonymous`), and atomic CAS headers (`If-None-Match` / `x-oss-forbid-overwrite`).
  - Upgraded `iceberg_rest` with OAuth2 Client Credentials auto-refresh, AWS SigV4 REST signing (AWS Glue / S3 Tables), scoped `vended_credentials` with proactive refresh (Apache Polaris / Lakekeeper / Project Nessie / Unity Catalog), live `deltaring doctor` checks, and Iceberg v2 overwrite support.
  - Upgraded `files` to streaming `ArrowWriter` Parquet (`zstd`/`snappy`/`none`), JSONL, and CSV with Hive `col=val` partitioning (`partition_by`, `exclude_partition_cols`, `infer_hive_partitions`).
- **Search, Cache & Streaming Ecosystem**:
  - **Elasticsearch / OpenSearch (`kind: elasticsearch` / `opensearch`)**: Pooled HTTPS parallel `_bulk` NDJSON sink (deterministic `_id`, per-document ordering, `429` partial retry, `partial_update`, `refresh`) and PIT / `search_after` sliced batch source (`none | basic | api_key | bearer | sigv4` for `es`/`aoss`).
  - **Redis / Valkey (`kind: redis`)**: Pure-Rust synchronous pipelined RESP2/RESP3 TCP + `rustls` client with Redis Cluster CRC16 `-MOVED`/`-ASK` routing, `SCAN` snapshots, Redis Streams `XREAD` CDC, and pipelined `hash` / `json_string` / `stream` sink.
  - **Kafka Schema Registry (`kind: kafka` + `schema_registry:`)**: Native Confluent / Redpanda / Karapace 5-byte wire header (`0x00 + 4B schema_id`) with pure-Rust **Avro**, **Protobuf**, and **JSON Schema** columnar codecs (zero `apache-avro`).
  - **NATS JetStream (`kind: nats`)**: Pure-Rust synchronous TCP + `rustls` JetStream Pull source (`durable_consumer`, contiguous watermark acking) and `Nats-Msg-Id`-deduplicated sink.
- **Pure-HTTPS Cloud Data Warehouses & HTTP Bulk Sink (Zero gRPC)**:
  - Added shared pure-Rust RS256 JWT signing and token caching (`auth_jwt.rs`).
  - **Google BigQuery (`kind: bigquery`)**: Service Account RS256 JWT / GCE Metadata / Bearer auth, free multipart/resumable Parquet & NDJSON Load Jobs (`jobId` dedup + atomic staging `MERGE INTO`), append-only `streaming_insert`, and parallel `tabledata.list` / `watermark_column` batch source.
  - **Snowflake (`kind: snowflake`)**: Key-Pair RS256 JWT over Snowflake SQL REST API v2 (`requestId` dedup + `202` polling), `direct_sql` & high-throughput `external_s3_stage` Parquet `COPY INTO` / `MERGE INTO`, and `watermark_column` batch source.
  - **Generic HTTP / Webhook Bulk Sink (`kind: http`)**: Parallel pooled HTTPS `POST`/`PUT` sink (`json_array` / `ndjson` / `cdc_json`, Basic / Bearer / API Key / `HMAC-SHA256`, `Idempotency-Key`, configurable `retry_statuses` and `Retry-After` backoff).
- **Templates & Benchmark Tracks**:
  - Added 6 new production YAML templates under `examples/jobs/` (12 total, 100% synced with `.env.example` and validated by `examples_yaml_validate`).
  - Added standardized `mysql-to-clickhouse` and `pg-to-iceberg-s3` benchmark tracks in `benchmarks/`.

### Changed — Cloud Database Compatibility & Tech-Debt Cleanup
- **Cloud PostgreSQL & MySQL Compatibility**: Hardened TLS, read-replica, and `deltaring doctor` checks across AWS RDS, Alibaba Cloud RDS, PolarDB, Supabase, Neon, openGauss, MariaDB 10/11 GTID, TiDB, and OceanBase (`flavor`, `startup_options`, connection-pooler-safe session setup, version-gated catalog queries, and dialect-aware MySQL upsert syntax).
- **Unified Iceberg & Core Formatting Cleanup**: Retired legacy `LocalIcebergV2*` and unused `LakehouseTableSink` / `SinkCommitReceipt` (~1,000 lines removed), unifying local and object-store Iceberg onto `SyncIcebergV2*` + `SyncObjectBackend`; consolidated date, timestamp, and decimal formatting utilities into `deltaring-core::fmt_util`.

### Fixed — Reliability, Security & Correctness Hardening
- **Microkernel, Planner & Checkpoints**:
  - Hardened staged ring checkpoint persistence and `MirroredCheckpointFs` split-brain / lagging-mirror recovery; bounded `SlateDb` multi-get concurrency and checkpoint history retention.
  - Rejected plaintext `PrivacyMaskConfig.key` during `deltaring eject` (requiring `${ENV:VAR}` runtime lookup); fixed nested `Struct`/Dictionary/REE/Union edge cases, short-circuit `CASE`/`COALESCE` fault handling, `AS OF JOIN`, `LEFT JOIN`, `EventTimeWindow`, `PkDeduplicateUpsert`, and `OnlineMomentsFaer` incremental Ridge updates.
  - Enforced 1-bit `dlq_mask` atomic update-pair isolation and exact 5-term Iron Ledger accounting across dirty rows and retractions.
- **Runner, VOQ, Recovery & Security**:
  - Eliminated shutdown deadlocks in parallel split/backfill pools and IPC sidecar transport; bounded Fjall VOQ backlog drains and Zstd IPC decompression.
  - Closed privacy-masking bypasses across `SIGHUP` table additions, `recover-table`, `reconcile --repair`, `dry-run`, and `dlq replay`; enforced `daemon.lock` across maintenance commands; hardened `deltaring-mongo-sidecar` ephemeral mTLS PEM permissions and driver timeouts.
  - Added preflight rejection of `write_mode: overwrite_table` / `overwrite_partition:<value>` on streaming `snapshot_then_cdc` / `cdc_only` jobs, and expanded secret redaction across CLI output, `doctor`, sidecar, and `Debug` implementations.
- **Connector Hardening (All 16 Connectors)**:
  - **PostgreSQL**: Enforced SCRAM-SHA-256 server-signature mutual authentication, `COPY BINARY` fallback for long-tail cast types, recursive SQL `ARRAY[...]` formatting, live `ALTER TABLE` OID normalization, and TOAST/partitioned-table CDC hardening.
  - **MySQL**: Preserved exact `DECIMAL` primary-key precision, collation-aware PK normalization, MariaDB/PolarDB binlog checksums and GTID/XA fencing, and binary/JSON decoder overflow and DAG-bomb guards.
  - **Iceberg & Files**: Preserved Iceberg `field_id` across `RenameColumn`/`DropColumn`/`AddColumn`/`WidenType`/`RelaxNullable`, propagated partition specs/manifests across schema evolution and overwrite commits, hardened partition transform timestamp bounds, classified ambiguous REST commit outcomes, and enforced append-only `files` sink writes.
  - **Streaming, Search, OLAP & Cloud DW**: Hardened Kafka KIP-98 idempotent/transactional durability and multi-broker VIP/leader eviction; NATS contiguous watermark ACK tracking; Redis Cluster slot grouping, Stream `_op` handling, and `overwrite_table` rejection; ClickHouse monotonic `_version` and chunked source pagination; Doris/StarRocks full-row upsert and non-empty `overwrite_table` 2PC guards; BigQuery append-only `streaming_insert` enforcement and `incremental_batch` `watermark_column` requirement; Snowflake `account`/`external_stage` validation; unconditional HTTP `https -> http` redirect downgrade blocking.
- **Test Verification**: Expanded automated workspace test coverage from `538` to `1,030+` passing tests while maintaining `OVER_400_COUNT=0`, `UNSAFE_SITE_FILES=2`, and zero new third-party dependencies.

## [0.3.0] - 2026-12-19

### Performance & Engine Upgrades
- **PostgreSQL Snapshot & CDC Pipeline**:
  - Replaced row-by-row snapshot queries with wire-speed `COPY (FORMAT BINARY / TEXT)` streaming and `pg_stats` histogram-based range splitting, avoiding expensive `COUNT(*)` / full-index scans when planning splits.
  - Added `BufferedCdcStream` to decouple logical WAL socket reads from downstream decode and sink commits.
- **MySQL 8.0 Snapshot & Native Binlog**:
  - Switched MySQL snapshot split planning to `O(1)` PK range probes and tightened native Binlog Row v2 decoding.
  - Verified on isolated 3-container MySQL 8.0 -> ClickHouse 24 E2E (`1M` snapshot + `50k` mixed Binlog CDC): `903,805 rows/s` (`1.11 s`), CDC catch-up `110.1 ms`, `14.3 MiB` RSS, exact row/sum match (`1,015,001 rows, sum=50,009,801.00`).
- **ClickHouse High-Throughput Ingest**:
  - Pre-encoded `ArrowStream` buffers during `prepare_epoch` with reusable ingest buffers and 4-way parallel chunk HTTP POST, lifting single-table PG -> ClickHouse snapshot throughput to `795,718 rows/s` (`12.57 s`, `112.71 MiB/s`) and 32-table throughput to `1,503,146 rows/s` (`6.65 s`, `200.26 MiB/s`).
- **Iceberg v2 Streaming Writer & Bounded-Memory Compaction**:
  - Replaced full-batch in-memory buffering with a unified 4-way parallel streaming Parquet writer and bounded-memory `deltaring compact`.
  - Cut single-table 10M-row Iceberg peak RSS `5.2x` from `1,724.4 MiB` down to `330.8 MiB`, shortened single-table compaction from `14.70 s` to `5.31 s` (`5.69 s` on 32 tables), and raised snapshot throughput to `646,891 rows/s` (1 table) and `1,421,607 rows/s` (32 tables).
- **Multi-Table Parallel Backfill & Batched Snapshot Commits**:
  - Added 8-way multi-table parallel backfill and batched parallel snapshot commits in the runner, cutting 32-table snapshot wall time from `27.23–33.18 s` down to `6.65–7.03 s`.

### Verified Cloud Benchmarks (`v0.3.0`, commit `83e656a`)
- Measured on 8-vCPU `AMD EPYC 9754` / `30.5 GiB` RAM Linux 6.8 / Docker 29.10 (`10,000,000` snapshot rows + `500,000` mixed live CDC, exact Oracle parity PASS across all tracks):
  - **PG -> ClickHouse (32 tables)**: `1,503,146 rows/s` (`6.65 s`, `28.1x` vs Debezium), `907.0 ms` CDC catch-up (`7.8x` faster), `325.4 MiB` peak RSS (`16.7x` less RAM), `22.33 s` 65,536-VNode reconcile.
  - **PG -> ClickHouse (1 table)**: `795,718 rows/s` (`12.57 s`, `14.4x` vs Debezium), `3,109.9 ms` CDC catch-up, `189.2 MiB` peak RSS (`21.3x` less RAM), `34.60 s` reconcile.
  - **PG -> Iceberg v2 (32 tables)**: `1,421,607 rows/s` (`7.03 s`), `1,164.5 ms` CDC catch-up, `372.8 MiB` peak RSS, `5.69 s` compaction.
  - **PG -> Iceberg v2 (1 table)**: `646,891 rows/s` (`15.46 s`), `2,863.5 ms` CDC catch-up, `330.8 MiB` peak RSS, `5.31 s` compaction.

## [0.2.0] - 2026-12-18

### Added
- **7-Stage Microsecond Profiling (`S0`)**:
  - Track `source_decode`, `voq_dequeue`, `ring_compute`, `lowering`, `fingerprint`, `sink_prepare`, and `commit_ack` microsecond timings per table in `status.json` and Prometheus `deltaring_stage_duration_microseconds_total` / `deltaring_stage_epochs_timed_total` (zero wall-clock reads inside `deltaring-ring`).
- **Multi-Table Parallel Prepare, Group-Commit & Parallel Partition Encoding (`S1`)**:
  - New `limits.table_parallelism` (`0` = auto `min(16, max(1, CPUs - 2))`, `1` = serial, `2..=64` = scoped sync thread pool) executing independent table stages in parallel with LPT dispatch while preserving canonical-order manifests and bit-identical Iron Ledgers (`5.00x` CPU / `6.13x` disk speedup on 8 workers).
  - Atomic Group-Commit collapses `2 * M` serial `sync_manifest.json` fsyncs per round down to 2 atomic saves for both `TwoPhase` and `AtomicCas` / `IdempotentReplay` sinks with parallel `sink.commit_epoch`.
  - Moved Iceberg Parquet/Avro encoding & uploads into `prepare_epoch` with zero-alloc partition grouping and parallel wide-table partition encoding (`4.13x` CPU / `3.13x` disk speedup on 8 partitions), and skipped redundant Arrow IPC payload hashing outside `IdempotentReplay + Upsert`.
- **Self-Healing Mirrored Checkpoints (`S2`)**:
  - New `CheckpointFs` abstraction (`LocalCheckpointFs`, `MirroredCheckpointFs`, `ObjectStoreCheckpointFs`) configured via `state.checkpoint_mirror` (`dir`, `s3`, or `use_sink_s3: true`, with `on_mirror_error: warn | fail_closed`).
  - Dual-writes checkpoints and automatically read-repairs corrupted or wiped primary manifests/Parquet state from the mirror while failing closed if both copies are corrupt; exposes `deltaring_checkpoint_repairs_total`, `deltaring_checkpoint_mirror_lagging`, and `deltaring_checkpoint_mirror_write_errors_total`.
- **Zero-Dependency Deterministic Simulation Testing (`S3`)**:
  - New `s3_dst_simulation` suite (`DELTARING_DST_SEED` / `DELTARING_DST_SEEDS`) injecting out-of-order concurrent execution, disk bitflips/truncations/wipes/lost renames, mirror outages, CDC disconnects/rewinds, and `TwoPhase`/`AtomicCas` post-commit dropped ACKs across 200 seeds (600 fault runs, 100% bit-exact oracle match).
- **32-Table Reproducible Benchmark Tracks & Cloud `prod` Verification (`benchmarks/`)**:
  - Added `pg-to-iceberg-multi`, `pg-to-clickhouse-multi`, and fair `baseline-debezium-clickhouse-multi` (`tasks.max=4`) tracks (`--tracks multi --multi-tables 32`).
  - Verified on 8-vCPU `AMD EPYC 9754` / 30 GiB Linux (`10M` snapshot + `500k` mixed CDC): DeltaRing -> ClickHouse achieved `414.8k rows/s` snapshot (`7.49x` vs Debezium), `2.04 s` CDC tail catch-up (`3.97x` faster), and `68.1 MiB` peak RSS (`59.1x` less RAM); on 32 tables, `367.3k rows/s` snapshot (`6.88x`), `1.30 s` CDC catch-up (`5.48x` faster, `0.88 s` on Iceberg), and `105.7 MiB` peak RSS (`51.3x` less RAM).

### Performance
- **Columnar PG Logical WAL Micro-Batching & `OrderedOpStream` Coalescing**:
  - Added `cdc_stream_batch` to coalesce contiguous small text-format `pgoutput` DML tuples per `(table, xid, subxid)` into columnar Arrow batches (up to `2,048` rows, flushing immediately on `Commit` / idle) while skipping redundant TOAST caching on `< 512 B` columns, and coalesced multi-batch `OrderedOpStream` outputs in `lowering.rs`—cutting 500k live CDC catch-up from `50.7 s` down to `2.04 s` (`24.8x` faster) and cutting single-table ClickHouse peak RSS from `319 MiB` down to `68.1 MiB`.
- **$O(N)$ Iceberg v2 Compaction & Disjoint Monotonic Upsert Fast Path**:
  - Replaced per-file Equality Delete reloading/re-merging in `compact_iceberg_table` with a single per-partition `HashMap<key, max_del_seq>` lookup, and skipped redundant Equality Delete files for strictly monotonic disjoint `Int64` PK upserts on fresh empty Iceberg tables (conservatively disabled on restart)—cutting 10M-row `deltaring compact` from `549 s` down to `14.7 s` (`37.4x` faster; `10.9 s` across 32 tables).

## [0.1.1] - 2026-12-17

### Fixed
- **ClickHouse & Cross-Engine `TIMESTAMPTZ` Schema Alignment**:
  - Preserve timezone qualifiers in ClickHouse auto-DDL (`DateTime('UTC')`, `DateTime64(3/6, 'UTC')`, IANA zones with validation) and parse them back losslessly during `system.columns` reflection instead of dropping timezone metadata.
  - Allow lossless UTC-vs-naive `Timestamp` superset matching in `plan_sink_table_schema` (used across `align_sink_table_schema`, `deltaring doctor`, Doris/StarRocks, MySQL, and PostgreSQL sinks) while continuing to reject non-UTC wall-clock shifts.
- **PostgreSQL `REPLICA IDENTITY FULL` `UpdateBefore` Emission**:
  - Emit `RowKind::UpdateBefore` (`-1`) ahead of `RowKind::UpdateAfter` (`+1`) on unchanged-PK `UPDATE`s when `OldTuple::Full` is present, restoring bit-exact 65,536-VNode `deltaring reconcile` checkpoint checksums and zero-`FINAL` ClickHouse `CollapsingMergeTree` Z-set (`sum(amount * sign)`) parity.
- **Reproducible Benchmark Suite (`benchmarks/`)**:
  - Unwrap `live_status` from `deltaring status --json`, fail fast with container logs when any sync container exits, guard ClickHouse entrypoint init restarts, and fix the Debezium 3.7.1 + Kafka 3.9 KRaft baseline (`unzip` plugin install, KRaft listener/`appuser` log dir, single-partition ordering, and Debezium 3.x `delete.tombstone.handling.mode: rewrite`).

## [0.1.0] - 2026-12-16

Initial public release of **DeltaRing** (`deltaring`, `deltaringd`, and `deltaring-mongo-sidecar`).

### Highlights
- **Single-Job Process Runtime**: Declarative strict YAML 1.2 (`job.yaml`) and precompiled `job.pb` execution; batch modes (`full_snapshot`, `incremental_batch`) exit `0` with a JSON 5-term Iron Ledger summary, and streaming modes (`snapshot_then_cdc`, `cdc_only`) multiplex 200+ tables per process with graceful `SIGTERM`/`SIGINT` drain and `< 5 ms` `SIGHUP` hot-reload.
- **Native Safe Rust Connectors & Unified `rustls` TLS/mTLS**:
  - **PostgreSQL 16**: `SCRAM-SHA-256`/`MD5`, `ctid` & PK splits, `pgoutput` v1/v2 streaming transactions, partitioned table folding, `COPY BINARY` & `Prepared2Pc`.
  - **MySQL 8.0 / MariaDB**: `caching_sha2_password` & `mysql_native_password`, Binlog Row v2 / GTID, Zstd `Transaction_payload_event`, failover GTID re-seek, `Xa2Pc`.
  - **Apache Iceberg v2 & Object Storage Files**: Local FS, S3 HTTPS SigV4 (`If-None-Match` CAS), Iceberg REST Catalog, hidden partitions, Equality Deletes, and JVM-free `deltaring compact`.
  - **ClickHouse 24+**: Coalesced `ArrowStream` HTTP/HTTPS writes, zero-HashMap Z-set `+1/-1` mapping for `CollapsingMergeTree` / `VersionedCollapsingMergeTree`, `ReplacingMergeTree`, and deduplication tokens.
  - **Apache Doris / StarRocks**: Multi-FE HA failover, live `DESCRIBE` reflection, dynamic date partitions, and zero-HashMap `__op` `TwoPhase` Stream Load.
  - **Apache Kafka 3.9+**: Pure-Rust wire protocol (zero `rdkafka`), SASL `PLAIN`/`SCRAM-SHA-256`, Snappy/LZ4/Zstd, 5 columnar codecs, transactional `Produce`.
  - **Enterprise Sidecars**: Isolated `deltaring-mongo-sidecar` (official `mongodb 3.6` driver) and ADBC/IPC bridges for Oracle and SQL Server.
- **Stateful Compute, Privacy & Day-2 Operations**:
  - Stateful ANSI `SELECT` SQL (`INNER`/`LEFT JOIN`, causal `AS OF JOIN`, `TUMBLE`/`HOP` windows, `ROW_NUMBER() = 1` dedup, watermark State TTL) and `deltaring eject` to Safe Rust.
  - Stateless multi-column Arrow C ABI v2 Wasm plugins, `C2` zero-copy cross-table HMAC privacy masking, `P4` HTTPS micro-batch callouts with L0 replay cache, `C1` 65,536-VNode `reconcile --repair`, `C3` `shadow-diff`, `doctor`, `dry-run`, `diff`, `status`, `dlq`, and `recover-table`.
- **Distribution & Docs**:
  - Multi-arch Linux prebuilt binaries (`x86_64` & `aarch64`) on GitHub Releases and multi-arch container images (`linux/amd64` + `linux/arm64`) on GHCR.
  - 3-minute Docker Compose quickstarts (`pg-to-iceberg`, `pg-to-clickhouse`) and bilingual VitePress documentation site.
