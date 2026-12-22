# Google BigQuery（`kind: bigquery`）

纯 Rust HTTPS REST 连接器（零 gRPC / `tonic`），内置原生 RS256 Service Account JWT、GCE 元数据与 Bearer 认证；目标端支持免费的 Parquet/NDJSON Load Job（`jobId` 幂等去重 + 暂存表原子 `MERGE INTO`）以及纯追加 `streaming_insert`。

---

## 核心能力

| 维度 | Source（源端） | Sink（目标端） |
| :--- | :--- | :--- |
| 支持的 `read_mode` | `full_snapshot`、`incremental_batch` *（必填 `watermark_column`）* | — |
| 支持的 `write_mode` | — | `load_job`：`upsert`、`append`、`overwrite_table` *（批模式）*；`streaming_insert`：仅 `append` |
| 交付等级 | — | `load_job`：`IdempotentReplay`；`streaming_insert`：`AtLeastOnce` |
| 局部列更新 | — | 否 |
| 在线 DDL | REST 表元数据反射 | 自动建表与列演进 |

---

## Source 参数表

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `project_id` / `dataset` / `table` | `string` | 是 | — | BigQuery 项目 ID、数据集与表名。 |
| `location` | `string` | 否 | `US` | 作业处理区域（如 `US`、`EU`、`asia-northeast1`）。 |
| `auth_mode` | `string` | 否 | `service_account` | `service_account` \| `gce_metadata` \| `bearer_token`。 |
| `credentials_path` / `credentials_json` | `path` / `string` | SA | `null` | `auth_mode: service_account` 时二选一必填（JSON 请用 `${ENV:...}`）。 |
| `bearer_token` | `string` | Bearer | `null` | `auth_mode: bearer_token` 时必填。 |
| `watermark_column` | `string` | 增量 | `null` | `read_mode: incremental_batch` 时必填。 |
| `pk_columns` | `list<string>` | 否 | `[]` | 声明逻辑主键列供下游使用。 |
| `page_rows` / `split_rows` | `usize` | 否 | `10000` / `100000` | 分页拉取行数与分片目标行数（`> 0`）。 |
| `endpoint_override` | `string` | 否 | `https://bigquery.googleapis.com` | 自定义 REST 地址（模拟器或私有终端节点）。 |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | 否 | `5000` / `60000` | HTTP 超时与统一 HTTP `tls:` 配置块。 |

---

## Sink 参数表

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `project_id` / `dataset` | `string` | 是 | — | 目标项目 ID 与数据集。 |
| `table_name` | `string` | 否 | 同源表名 | 覆写目标表名（仅单表作业）。 |
| `location` | `string` | 否 | `US` | 作业处理区域。 |
| `auth_mode` / `credentials_path` / `credentials_json` / `bearer_token` | — | 是* | `service_account` | 同源端认证选项。 |
| `load_format` | `string` | 否 | `parquet` | Load Job 上传格式：`parquet` \| `ndjson`。 |
| `write_strategy` | `string` | 否 | `load_job` | `load_job`（支持 `upsert`/删除/`overwrite_table`，经暂存表 `MERGE` 与幂等 `TRUNCATE`）或 `streaming_insert`（仅追加，`AtLeastOnce`）。 |
| `staging_expiration_secs` | `u64` | 否 | `3600` | 临时暂存表过期时间（秒，`> 0`）。 |
| `drop_column_policy` / `require_exact_once` | — | 否 | `keep_nullable` / `false` | 开启 `require_exact_once: true` 会拒绝 `streaming_insert`。 |
| `endpoint_override` / `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | 否 | `5000` / `60000` | 自定义地址、超时与统一 HTTP `tls:` 配置块。 |

### Sink 配置示例

```yaml
sink:
  kind: bigquery
  project_id: "${ENV:BQ_PROJECT_ID}"
  dataset: analytics_raw
  location: US
  auth_mode: service_account
  credentials_json: "${ENV:BQ_SERVICE_ACCOUNT_JSON}"
  load_format: parquet
  write_strategy: load_job
  staging_expiration_secs: 3600
  tls:
    mode: verify_full
```

完整模板：[`examples/jobs/pg_to_bigquery.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_bigquery.yaml)。
