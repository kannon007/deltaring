# Elasticsearch 与 OpenSearch（`kind: elasticsearch` / `kind: opensearch`）

纯 Rust 连接池化 HTTPS 检索连接器，源端支持 PIT + `search_after` 并发分片批读，目标端支持并发 `_bulk` NDJSON 写入（`+1` 写入/更新、`-1` 删除、`429` 局部重试、重试防重复清空保护以及 Amazon OpenSearch / Serverless `aoss` SigV4 签名）。

`kind: opensearch` 与 `kind: elasticsearch` 完全等效。

---

## 核心能力

| 维度 | Source（源端） | Sink（目标端） |
| :--- | :--- | :--- |
| 支持的 `read_mode` | `full_snapshot`、`incremental_batch` | — |
| 支持的 `write_mode` | — | `upsert`、`append`、`overwrite_table` *（仅批模式，清空前先校验待提交分片）* |
| 交付等级 | — | `IdempotentReplay`（基于 `id_columns` / 主键生成确定性 `_id`） |
| 局部列更新 | — | 可选开启 `partial_update: true` |
| 认证方式 | `none`、`basic`、`api_key`、`bearer`、`sigv4`（`es` / `aoss`） | 同左 |

---

## Source 参数表

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `endpoints` | `list<string>` | 是 | — | 一个或多个 HTTP/HTTPS 集群节点地址。 |
| `index` | `string` | 是 | — | 源索引名或通配符。 |
| `auth_mode` | `string` | 否 | `none` | `none` \| `basic` \| `api_key` \| `bearer` \| `sigv4`。 |
| `user` / `password` / `api_key` / `token` | `string` | 认证 | `null` | 认证凭据（`${ENV:...}`）。 |
| `sigv4_service` / `sigv4_region` | `string` | SigV4 | `es` / `us-east-1` | OpenSearch 域填 `es`，OpenSearch Serverless 填 `aoss`。 |
| `aws_access_key_id` / `aws_secret_access_key` / `aws_session_token` | `string` | 否 | IAM 链 | 可选显式 AWS SigV4 密钥。 |
| `watermark_field` | `string` | 否 | `null` | `incremental_batch` 增量范围查询水位字段。 |
| `pit_keep_alive` | `string` | 否 | `5m` | Point-In-Time 快照保活时长。 |
| `slices` / `page_size` | `usize` | 否 | `4` / `4096` | PIT 并发分片数与每页文档数（`> 0`）。 |
| `schema` / `pk_columns` | `list` | 否 | `[]` / `["_id"]` | 可选显式列类型与主键声明。 |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | 否 | `5000` / `30000` | HTTP 超时与统一 HTTP `tls:` 配置块。 |

---

## Sink 参数表

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `endpoints` | `list<string>` | 是 | — | 目标节点地址列表。 |
| `index` | `string` | 否 | 同源表名 | 覆写目标索引名（仅单表作业）。 |
| `auth_mode` / 凭据 / `sigv4_*` / `aws_*` | — | 否 | `none` | 同源端认证选项。 |
| `id_columns` | `list<string>` | 否 | 同源主键 | 拼接文档 `_id` 的列名列表。 |
| `id_delimiter` | `string` | 否 | `_` | 多主键拼接 `_id` 的分隔符。 |
| `partial_update` | `bool` | 否 | `false` | 设为 `true` 时走 `_bulk` `update`（`doc_as_upsert: true`）并按 `changed_cols_mask` 局部更新。 |
| `refresh` | `string` | 否 | `"false"` | 索引刷新策略：`"false"` \| `"wait_for"` \| `"true"`。 |
| `max_bulk_docs` / `max_bulk_bytes` | `usize` | 否 | `5000` / `5 MiB` | 单批文档数与字节上限（`>= 1024` 字节）。 |
| `parallel_workers` | `usize` | 否 | `4` | 并发 `_bulk` 通道数（`> 0`）。 |
| `drop_column_policy` / `require_exact_once` | — | 否 | `keep_nullable` / `false` | 目标端通用策略。 |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | 否 | `5000` / `30000` | HTTP 超时与统一 HTTP `tls:` 配置块。 |

### Sink 配置示例

```yaml
sink:
  kind: elasticsearch       # 或 opensearch
  endpoints: ["https://es-node1.internal:9200", "https://es-node2.internal:9200"]
  auth_mode: api_key
  api_key: "${ENV:ES_API_KEY}"
  id_columns: [order_id]
  partial_update: false
  refresh: "false"
  max_bulk_docs: 5000
  max_bulk_bytes: 5242880
  parallel_workers: 4
  tls:
    mode: verify_full
```

完整模板：[`examples/jobs/pg_to_elasticsearch.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_elasticsearch.yaml)。
