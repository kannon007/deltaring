# Production Connector Setup Guide

This guide covers database prerequisites, permissions, and verified `job.yaml` patterns for DeltaRing's three primary production pipelines.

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

### S3 & Compaction Notes

- S3 endpoints use pooled HTTPS SigV4 with `If-None-Match` conditional commits (`412` CAS) for atomic Iceberg v2 metadata swaps.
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
3. Set a unique `source.server_id` per DeltaRing job process and keep `use_gtid: true` so failover re-seek works cleanly across MySQL primaries/replicas.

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
- Configure `partition_by_date` (`granularity: day | month`, `precreate_units`, `retention_units`) to let DeltaRing automatically pre-create and expire date partitions.

---

## 4. Other Curated Production Templates

- **Kafka (TLS + SASL SCRAM-SHA-256) -> PostgreSQL 2PC + `C2` Privacy Masking**: [examples/jobs/kafka_to_postgres.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/kafka_to_postgres.yaml)
- **MongoDB 7 (Official Driver Sidecar + TLS) -> Iceberg v2**: [examples/jobs/mongo_to_iceberg.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/mongo_to_iceberg.yaml)
- **PostgreSQL -> PostgreSQL with SQL Transform + HTTPS Callout + `C1` Reconcile**: [examples/jobs/pg_reconcile_and_shadow.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_reconcile_and_shadow.yaml)
- **Oracle / SQL Server (ADBC + IPC Sidecar)**: Configure `kind: oracle` / `kind: mssql` with isolated `sidecar_limits`; see [docs/SIDECAR_PROTOCOL.md](https://github.com/kannon007/deltaring/blob/main/docs/SIDECAR_PROTOCOL.md).
