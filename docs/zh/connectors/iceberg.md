# Apache Iceberg v2（`kind: iceberg`）

免 JVM 纯 Rust Apache Iceberg v2 读写与碎文件合并连接器，支持本地磁盘与各类 S3 兼容对象存储（**AWS S3、阿里云 OSS、腾讯云 COS、Cloudflare R2、MinIO、SeaweedFS**）。

---

## 核心能力

| 维度 | Source（源端） | Sink（目标端） |
| :--- | :--- | :--- |
| 支持的 `read_mode` | `full_snapshot`、`incremental_batch` *（仅限 `append` 快照）* | — |
| 支持的 `write_mode` | — | `upsert`（有主键自动写 Equality Delete）、`append`、`overwrite_table` *（仅批模式）* |
| 交付等级 | — | `AtomicCas`（基于 `If-None-Match` / `x-oss-forbid-overwrite` 原子提交元数据） |
| 隐藏分区 | 按 `PARQUET:field_id` 精确投影 | `identity`、`bucket[N]`、`truncate[W]`、`year`、`month`、`day`、`hour` |
| 在线 DDL 与合并 | 严格按 `PARQUET:field_id` 投影，杜绝删列再加列旧值复活 | 完整支持 `Rename`/`Drop`/`Add`/`Widen`/`Relax` + 免 JVM `deltaring compact` |

---

## Source 参数表

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `path` | `path` | 本地* | `""` | 本地 Iceberg 仓库根目录（*`path` 与 `s3` 二选一）。 |
| `s3` | `object` | 对象存储* | `null` | 统一 S3 配置块（详见 [对象存储文件 — 统一 `s3:` 配置](/zh/connectors/files#统一-s3-对象存储配置块)）。 |
| `namespace` | `string` | 否 | `default` | Iceberg 命名空间。 |
| `table` | `string` | 是 | — | Iceberg 表名。 |
| `pk_columns` | `list<string>` | 否 | `[]` | 显式声明主键列，供下游目标端使用。 |
| `from_snapshot_id` | `i64` | 否 | `null` | 从指定快照之后增量读取（或固定快照时间旅行）。 |
| `batch_size` | `usize` | 否 | `4096` | 每次扫描的 Arrow 批行数。 |

---

## Sink 参数表

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `path` | `path` | 本地* | `""` | 本地 Iceberg 仓库根目录（*`path` 与 `s3` 二选一）。 |
| `s3` | `object` | 对象存储* | `null` | 统一 S3 配置块（`endpoint`、`bucket`、`prefix`、`region`、`addressing_style`、`auth_mode`、`cas_header_mode`、`tls`）。 |
| `partition_by` | `list<object>` | 否 | `[]` | 隐藏分区规则：`{ column, transform?, name? }`（`transform` 默认 `identity`，支持 `bucket[N]`、`truncate[W]`、`year`/`month`/`day`/`hour`）。 |
| `target_namespace` | `string` | 否 | 同源 schema | 覆写目标命名空间。 |
| `table_name` | `string` | 否 | 同源表名 | 覆写目标表名（仅单表作业）。 |
| `drop_column_policy` | `string` | 否 | `keep_nullable` | `keep_nullable` \| `drop_column` \| `fail`。 |
| `require_exact_once` | `bool` | 否 | `false` | 精确一次预检开关。 |

### Sink 配置示例（S3 HTTPS + 自动合并）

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

> **免 JVM 碎文件合并**：可通过 `compact.auto_trigger_small_files` 自动触发，或定时执行 `deltaring compact job.yaml --target-file-mb 128 --keep-snapshots 5 --gc-orphans`，全程无需 Spark 集群。

完整模板：[`examples/jobs/pg_to_iceberg_tls.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_iceberg_tls.yaml)。
