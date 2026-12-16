# Changelog

All notable changes to DeltaRing are documented in this file.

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
