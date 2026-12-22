# Object Store & Local Files (`kind: files`)

Reads and writes **Parquet**, **JSONL**, and **CSV** datasets on local filesystems or any S3-compatible object store (**AWS S3, Alibaba Cloud OSS, Tencent COS, Cloudflare R2, MinIO, SeaweedFS**) with Hive `col=val` directory partitioning.

---

## Capabilities

| Feature | Source | Sink |
| :--- | :--- | :--- |
| Supported `read_mode` | `full_snapshot`, `incremental_batch` | — |
| Supported `write_mode` | — | **`append` only** (`upsert`, `overwrite_table`, and `overwrite_partition` are rejected fail-closed) |
| Formats | `parquet`, `jsonl`, `csv` | `parquet` (`zstd` / `snappy` / `none`), `jsonl`, `csv` |
| Hive Partitioning | `infer_hive_partitions: true` reads `col=val` path segments as columns | `partition_by: [...]` + `exclude_partition_cols` |
| Commit Guarantee | — | `AtomicCas` (immutable per-epoch files) |

---

## Source Options

Exactly **one** of `path` or `s3` must be specified.

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `path` | `path` | One of | `null` | Local directory root. |
| `s3` | `object` | One of | `null` | Unified S3 endpoint block (see below). |
| `prefix` | `string` | No | `""` | Sub-directory or object key prefix. |
| `glob` | `string` | No | `null` | Optional filename glob filter (e.g. `"*.parquet"`). |
| `format` | `string` | No | `parquet` | `parquet` \| `csv` \| `jsonl`. |
| `namespace` / `table` | `string` | No | `default` / `files` | Logical table identity exposed downstream. |
| `schema` | `list<ColumnSpec>` | No | `[]` | Explicit schema for CSV/JSONL (see [Type Mapping](/guide/formats#declarative-columnspec-type-table)). |
| `pk_columns` | `list<string>` | No | `[]` | Optional logical PK columns. |
| `delimiter` / `has_header` / `null_literal` | — | No | `","` / `true` / `null` | CSV parsing options. |
| `infer_hive_partitions` | `bool` | No | `false` | Extract Hive `col=val/` directory segments as columns. |
| `batch_size` | `usize` | No | `4096` | Rows per emitted Arrow batch. |

---

## Sink Options

Exactly **one** of `path` or `s3` must be specified.

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `path` / `s3` | — | One of | `null` | Local root or unified `s3:` endpoint block. |
| `prefix` | `string` | No | `""` | Output prefix inside bucket or local directory. |
| `format` | `string` | No | `parquet` | `parquet` \| `csv` \| `jsonl`. |
| `compression` | `string` | No | `zstd` | Parquet compression: `zstd` \| `snappy` \| `none`. |
| `target_namespace` / `table_name` | `string` | No | source | Target output directory overrides. |
| `partition_by` | `list<string>` | No | `[]` | Columns used to create Hive `col=val/` subdirectories. |
| `exclude_partition_cols` | `bool` | No | `false` | Omit partition columns from file payload when encoded in directory path. |
| `max_rows_per_file` | `usize` | No | `65536` | Row rolling threshold per file (`> 0`). |
| `max_bytes_per_file` | `usize` | No | `67108864` | Byte rolling threshold per file (`64 MiB`, `> 0`). |
| `delimiter` / `write_header` / `null_literal` | — | No | `","` / `true` / `null` | CSV writer formatting options. |
| `drop_column_policy` / `require_exact_once` | — | No | `keep_nullable` / `false` | Standard sink guards. |

---

## Unified `s3:` Endpoint Options

Shared across `iceberg`, `iceberg_rest`, `files`, `snowflake` (`external_s3_stage`), and `state.checkpoint_mirror.s3`:

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `endpoint` | `string` | Yes | — | Object store URL (e.g. `https://s3.us-east-1.amazonaws.com`, `https://oss-cn-hangzhou.aliyuncs.com`). |
| `bucket` | `string` | Yes | — | Bucket name. |
| `prefix` | `string` | No | `""` | Key prefix inside the bucket. |
| `region` | `string` | No | `us-east-1` | SigV4 signing region. |
| `addressing_style` | `string` | No | `auto` | `auto` \| `path` \| `virtual_hosted`. |
| `auth_mode` | `string` | No | `auto` | `auto` \| `static` \| `env` \| `web_identity` \| `ecs` \| `imdsv2` \| `profile` \| `anonymous`. |
| `access_key` / `secret_key` / `session_token` | `string` | Static | `null` | Required when `auth_mode: static` (use `${ENV:...}`). |
| `role_arn` / `web_identity_token_file` / `profile` | `string` | No | `null` | Optional STS IRSA / shared profile selectors. |
| `cas_header_mode` | `string` | No | `auto` | Conditional write header: `auto` \| `if_none_match` \| `oss_forbid_overwrite`. |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | No | `5000` / `30000` | HTTP timeouts and unified HTTP `tls:` block. |

### Sink YAML Example

```yaml
sink:
  kind: files
  s3:
    endpoint: "https://oss-cn-hangzhou.aliyuncs.com"
    bucket: "${ENV:OSS_BUCKET}"
    addressing_style: virtual_hosted
    auth_mode: auto
    cas_header_mode: oss_forbid_overwrite
    tls:
      mode: verify_full
  prefix: raw/orders
  format: parquet
  compression: zstd
  partition_by: [dt]
  exclude_partition_cols: true
```
