# Apache Iceberg v2 (`kind: iceberg`)

JVM-free, pure-Rust Apache Iceberg v2 reader, transactional writer, and small-file compactor supporting local filesystems and all S3-compatible cloud object stores (**AWS S3, Alibaba Cloud OSS, Tencent COS, Cloudflare R2, MinIO, SeaweedFS**).

---

## Capabilities

| Feature | Source | Sink |
| :--- | :--- | :--- |
| Supported `read_mode` | `full_snapshot`, `incremental_batch` *(append-only snapshots)* | — |
| Supported `write_mode` | — | `upsert` (Equality Deletes when keyed), `append`, `overwrite_table` *(batch only)* |
| Commit Guarantee | — | `AtomicCas` (atomic metadata pointer CAS via `If-None-Match` / `x-oss-forbid-overwrite`) |
| Hidden Partitions | Reads partitioned tables via `PARQUET:field_id` | `identity`, `bucket[N]`, `truncate[W]`, `year`, `month`, `day`, `hour` |
| Online DDL & Compaction | Strict `PARQUET:field_id` projection (no resurrection on `Drop+Add`) | Full `Rename`/`Drop`/`Add`/`Widen`/`Relax` + JVM-free `deltaring compact` |

---

## Source Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `path` | `path` | Local* | `""` | Local Iceberg warehouse root (*set either `path` or `s3`). |
| `s3` | `object` | S3* | `null` | Unified S3 endpoint block (see [Object Store Files — Unified `s3:` Options](/connectors/files#unified-s3-endpoint-options)). |
| `namespace` | `string` | No | `default` | Iceberg namespace. |
| `table` | `string` | Yes | — | Iceberg table name. |
| `pk_columns` | `list<string>` | No | `[]` | Optional explicit primary key columns for downstream sinks. |
| `from_snapshot_id` | `i64` | No | `null` | Start incremental read after a specific Iceberg snapshot ID (or pin time-travel). |
| `batch_size` | `usize` | No | `4096` | Arrow batch size per scan chunk. |

---

## Sink Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `path` | `path` | Local* | `""` | Local Iceberg warehouse root (*set either `path` or `s3`). |
| `s3` | `object` | S3* | `null` | Unified S3 endpoint block (`endpoint`, `bucket`, `prefix`, `region`, `addressing_style`, `auth_mode`, `cas_header_mode`, `tls`). |
| `partition_by` | `list<object>` | No | `[]` | Hidden partition specs: `{ column, transform?, name? }` (`transform` defaults to `identity`; supports `bucket[N]`, `truncate[W]`, `year`/`month`/`day`/`hour`). |
| `target_namespace` | `string` | No | source schema | Override target Iceberg namespace. |
| `table_name` | `string` | No | source table | Override target table name (single-table jobs only). |
| `drop_column_policy` | `string` | No | `keep_nullable` | `keep_nullable` \| `drop_column` \| `fail`. |
| `require_exact_once` | `bool` | No | `false` | Standard exact-once preflight guard. |

### Sink YAML Example (S3 HTTPS + Auto-Compaction)

```yaml
sink:
  kind: iceberg
  s3:
    endpoint: "https://s3.us-east-1.amazonaws.com"
    bucket: "${ENV:ICEBERG_S3_BUCKET}"
    prefix: warehouse/orders
    region: us-east-1
    addressing_style: auto
    auth_mode: auto
    cas_header_mode: auto
    tls:
      mode: verify_full
  partition_by:
    - column: created_at
      transform: day
  target_namespace: lake

compact:
  auto_trigger_small_files: 64
  target_file_mb: 128
  small_file_mb: 32
  min_input_files: 4
  keep_snapshots: 5
  gc_orphans: true
  orphan_min_age_ms: 86400000
```

> **JVM-Free Compaction**: Run `deltaring compact job.yaml --target-file-mb 128 --keep-snapshots 5 --gc-orphans` on a schedule or set `compact.auto_trigger_small_files` to merge small Parquet files and apply Equality Deletes without Spark.

See full template: [`examples/jobs/pg_to_iceberg_tls.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_iceberg_tls.yaml).
