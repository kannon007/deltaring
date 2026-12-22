# 对象存储与本地文件（`kind: files`）

流式读写本地磁盘或任意 S3 兼容对象存储（**AWS S3、阿里云 OSS、腾讯云 COS、Cloudflare R2、MinIO、SeaweedFS**）上的 **Parquet**、**JSONL** 与 **CSV** 数据集，支持 Hive `col=val` 目录分区。

---

## 核心能力

| 维度 | Source（源端） | Sink（目标端） |
| :--- | :--- | :--- |
| 支持的 `read_mode` | `full_snapshot`、`incremental_batch` | — |
| 支持的 `write_mode` | — | **仅支持 `append`**（`upsert`、`overwrite_table` 与 `overwrite_partition` 均显式拒绝） |
| 文件格式 | `parquet`、`jsonl`、`csv` | `parquet`（`zstd` / `snappy` / `none`）、`jsonl`、`csv` |
| Hive 分区 | `infer_hive_partitions: true` 自动反推路径中的 `col=val` 列 | `partition_by: [...]` + `exclude_partition_cols` |
| 交付等级 | — | `AtomicCas`（按纪元生成不可变文件） |

---

## Source 参数表

`path` 与 `s3` 必须且只能二选一。

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `path` | `path` | 二选一 | `null` | 本地目录路径。 |
| `s3` | `object` | 二选一 | `null` | 统一 S3 配置块（见下文）。 |
| `prefix` | `string` | 否 | `""` | 子目录或对象前缀。 |
| `glob` | `string` | 否 | `null` | 可选文件名通配符过滤（如 `"*.parquet"`）。 |
| `format` | `string` | 否 | `parquet` | `parquet` \| `csv` \| `jsonl`。 |
| `namespace` / `table` | `string` | 否 | `default` / `files` | 暴露给下游的逻辑表标识。 |
| `schema` | `list<ColumnSpec>` | 否 | `[]` | CSV/JSONL 显式列类型声明（见 [类型映射表](/zh/guide/formats#columnspec-声明式类型对照表)）。 |
| `pk_columns` | `list<string>` | 否 | `[]` | 可选主键列名。 |
| `delimiter` / `has_header` / `null_literal` | — | 否 | `","` / `true` / `null` | CSV 解析选项。 |
| `infer_hive_partitions` | `bool` | 否 | `false` | 从目录路径 `col=val/` 自动提取分区列。 |
| `batch_size` | `usize` | 否 | `4096` | 单批输出 Arrow 行数。 |

---

## Sink 参数表

`path` 与 `s3` 必须且只能二选一。

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `path` / `s3` | — | 二选一 | `null` | 本地目录或统一 `s3:` 配置块。 |
| `prefix` | `string` | 否 | `""` | 写出路径前缀。 |
| `format` | `string` | 否 | `parquet` | `parquet` \| `csv` \| `jsonl`。 |
| `compression` | `string` | 否 | `zstd` | Parquet 压缩算法：`zstd` \| `snappy` \| `none`。 |
| `target_namespace` / `table_name` | `string` | 否 | 同源 | 目标目录命名空间与表名覆写。 |
| `partition_by` | `list<string>` | 否 | `[]` | 按列生成 Hive `col=val/` 子目录。 |
| `exclude_partition_cols` | `bool` | 否 | `false` | 写出文件体时剔除已编码到目录路径中的分区列。 |
| `max_rows_per_file` | `usize` | 否 | `65536` | 单文件滚动行数上限（`> 0`）。 |
| `max_bytes_per_file` | `usize` | 否 | `67108864` | 单文件滚动字节上限（默认 `64 MiB`，`> 0`）。 |
| `delimiter` / `write_header` / `null_literal` | — | 否 | `","` / `true` / `null` | CSV 写出选项。 |
| `drop_column_policy` / `require_exact_once` | — | 否 | `keep_nullable` / `false` | 目标端通用策略。 |

---

## 统一 `s3:` 对象存储配置块

在 `iceberg`、`iceberg_rest`、`files`、`snowflake`（`external_s3_stage`）与 `state.checkpoint_mirror.s3` 中完全共用：

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `endpoint` | `string` | 是 | — | 对象存储地址（如 `https://s3.us-east-1.amazonaws.com`、`https://oss-cn-hangzhou.aliyuncs.com`）。 |
| `bucket` | `string` | 是 | — | 桶名。 |
| `prefix` | `string` | 否 | `""` | 桶内对象前缀。 |
| `region` | `string` | 否 | `us-east-1` | SigV4 签名区域。 |
| `addressing_style` | `string` | 否 | `auto` | 寻址风格：`auto` \| `path` \| `virtual_hosted`。 |
| `auth_mode` | `string` | 否 | `auto` | 凭据链：`auto` \| `static` \| `env` \| `web_identity` \| `ecs` \| `imdsv2` \| `profile` \| `anonymous`。 |
| `access_key` / `secret_key` / `session_token` | `string` | Static | `null` | `auth_mode: static` 时必填（请用 `${ENV:...}`）。 |
| `role_arn` / `web_identity_token_file` / `profile` | `string` | 否 | `null` | STS IRSA 或本地 Profile 选项。 |
| `cas_header_mode` | `string` | 否 | `auto` | 条件写原子头：`auto` \| `if_none_match` \| `oss_forbid_overwrite`。 |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | 否 | `5000` / `30000` | HTTP 超时与统一 HTTP `tls:` 配置块。 |

### Sink 配置示例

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
