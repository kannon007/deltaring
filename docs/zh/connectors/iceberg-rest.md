# Iceberg REST Catalog（`kind: iceberg_rest`）

纯 Rust Apache Iceberg REST Catalog 客户端，原生兼容 **AWS Glue Iceberg REST**、**AWS S3 Tables**、**Apache Polaris**、**Lakekeeper**、**Project Nessie** 与 **Unity Catalog**，内置 OAuth2 令牌自动刷新、AWS SigV4 REST 签名与临时凭据下发（`vended_credentials`）。

---

## 核心能力

| 维度 | Source（源端） | Sink（目标端） |
| :--- | :--- | :--- |
| 支持的 `read_mode` | `full_snapshot`、`incremental_batch` | — |
| 支持的 `write_mode` | — | `append`、`overwrite_table` *（仅批模式，采用 Iceberg v2 `"overwrite"` 原子快照替换）* |
| 交付等级 | — | `AtomicCas`（REST 乐观并发提交，自动处理 409 冲突重试） |
| 认证方式 | `none`、`bearer`、`basic`、`oauth2`、`sigv4`（`glue` / `s3tables`） | 同左 + `vended_credentials: true` |
| 在线 DDL | 最新扫描自动读取 `current_schema_id` | 完整支持 `Rename`/`Drop`/`Add`/`Widen`/`Relax` 并保留 `field_id` |

> **语义说明**：`IcebergRestSink` 支持追加与批模式 `overwrite_table`（`supports_upsert: false`、`supports_partition_overwrite: false`）。为防止绕过 REST 元数据引发脑裂，`deltaring compact` 会拒绝 `kind: iceberg_rest`。

---

## Catalog 与认证通用参数（Source & Sink）

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `uri` | `string` | 是 | — | REST Catalog 基础 URL（生产务必使用 `https://`）。 |
| `warehouse` | `string` | 否 | `null` | 传给 `/v1/config` 的仓库标识。 |
| `prefix` | `string` | 否 | `null` | 可选 Catalog 路由前缀覆写。 |
| `auth_mode` | `string` | 否 | 自动推断 | `none` \| `bearer` \| `basic` \| `oauth2` \| `sigv4`；未显式填写时按已提供凭据自动推断。 |
| `token` | `string` | Bearer | `null` | 静态 Bearer 令牌（`${ENV:...}`）。 |
| `user` / `password` | `string` | Basic | `null` | HTTP Basic 凭据。 |
| `oauth2_token_uri` | `string` | 否 | `<uri>/v1/oauth/tokens` | 自定义 OAuth2 令牌签发地址。 |
| `oauth2_client_id` / `oauth2_client_secret` | `string` | OAuth2 | `null` | `auth_mode: oauth2` 时必填。 |
| `oauth2_scope` | `string` | 否 | `null` | OAuth2 权限范围（如 `PRINCIPAL_ROLE:ALL`）。 |
| `sigv4_service` / `sigv4_region` | `string` | 否 | `glue` / `us-east-1` | AWS SigV4 服务名（`glue` 或 `s3tables`）与区域。 |
| `vended_credentials` | `bool` | 否 | `false` | 开启 `X-Iceberg-Access-Delegation: vended-credentials` 临时存储凭据。 |
| `s3` | `object` | 否 | `null` | 显式 S3 存储配置（开启 `vended_credentials: true` 时可省略）。 |
| `local_warehouse_dir` | `path` | 否 | `null` | 本地 `file://` 仓库根目录。 |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | 否 | `5000` / `30000` | HTTP 超时与统一 HTTP `tls:` 配置块。 |

---

## Source 与 Sink 专属参数

| 作用域 | 参数 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| **Source** | `namespace` / `table` | `string` | `default` / **必填** | Catalog 中的命名空间与表名。 |
| **Source** | `pk_columns` / `from_snapshot_id` / `batch_size` | — | `[]` / `null` / `4096` | 可选主键声明、增量起始快照与批行数。 |
| **Sink** | `target_namespace` / `table_name` | `string` | 同源 | 目标命名空间与表名覆写。 |
| **Sink** | `partition_by` | `list<object>` | `[]` | Iceberg v2 隐藏分区规则（`identity`、`bucket[N]`、`truncate[W]`、`year`/`month`/`day`/`hour`）。 |
| **Sink** | `drop_column_policy` / `require_exact_once` | — | `keep_nullable` / `false` | 目标端通用策略。 |

### Sink 配置示例（OAuth2 + Vended Credentials）

```yaml
sink:
  kind: iceberg_rest
  uri: "https://polaris.internal/api/catalog"
  warehouse: analytics
  auth_mode: oauth2
  oauth2_client_id: "${ENV:ICEBERG_OAUTH2_CLIENT_ID}"
  oauth2_client_secret: "${ENV:ICEBERG_OAUTH2_CLIENT_SECRET}"
  oauth2_scope: "PRINCIPAL_ROLE:ALL"
  vended_credentials: true
  target_namespace: lake
  partition_by:
    - column: event_ts
      transform: day
  tls:
    mode: verify_full
```

完整模板：[`examples/jobs/nats_to_iceberg_rest.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/nats_to_iceberg_rest.yaml)。
