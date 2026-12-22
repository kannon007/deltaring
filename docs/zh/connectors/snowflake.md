# Snowflake（`kind: snowflake`）

纯 Rust Snowflake SQL REST API v2 连接器，内置 RS256 密钥对 JWT 认证，目标端支持 `direct_sql` 批量直写与高吞吐 `external_s3_stage`（纯 Rust 上传对象存储 + `COPY INTO` + `MERGE INTO`）。

---

## 核心能力

| 维度 | Source（源端） | Sink（目标端） |
| :--- | :--- | :--- |
| 支持的 `read_mode` | `full_snapshot`、`incremental_batch` *（必填 `watermark_column`）* | — |
| 支持的 `write_mode` | — | `upsert` *（有主键）*、`append`、`overwrite_table` *（仅批模式）* |
| 交付等级 | — | `IdempotentReplay`（确定性 `requestId` + 合并幂等） |
| 局部列更新 | — | 否 |
| 在线 DDL | SQL REST 元数据反射 | 自动建表与 `ALTER TABLE` |

---

## 前置准备

- 在 Snowflake 中为同步账号绑定 RSA 公钥（`ALTER USER svc_deltaring SET RSA_PUBLIC_KEY='...'`），并通过 `private_key_path` 或 `private_key_pem`（`${ENV:...}`）提供 PKCS#8 私钥。
- 使用 `load_mode: external_s3_stage` 时，需提前创建指向对应 S3 桶的 External Stage。

---

## Source 参数表

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `account` | `string` | 是 | — | Snowflake 账号标识（`[A-Za-z0-9._-]+`，如 `orgname-acct` 或 `xy12345.us-east-1.aws`）。 |
| `user` | `string` | 是 | — | 登录用户名。 |
| `role` / `warehouse` | `string` | 否 | `null` | 可选角色与计算仓库名。 |
| `database` | `string` | 是 | — | 源数据库名。 |
| `schema` | `string` | 否 | `PUBLIC` | 源 Schema 名称。 |
| `table` | `string` | 否 | `null` | 单表范围（也可配合 `tables:` 多表过滤）。 |
| `private_key_path` / `private_key_pem` | `path` / `string` | 二选一 | `null` | RS256 JWT 认证所需的 RSA PKCS#8 私钥。 |
| `watermark_column` | `string` | 增量 | `null` | `read_mode: incremental_batch` 时必填。 |
| `pk_columns` | `list<string>` | 否 | `[]` | 可选主键列声明。 |
| `split_rows` | `usize` | 否 | `100000` | 分片目标行数（`> 0`）。 |
| `endpoint_override` | `string` | 否 | `https://<account>.snowflakecomputing.com` | 自定义 REST 地址（PrivateLink 或测试服务）。 |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | 否 | `5000` / `60000` | HTTP 超时与统一 HTTP `tls:` 配置块。 |

---

## Sink 参数表

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `account` / `user` / `database` / `schema` | `string` | 是* | `schema: PUBLIC` | 连接与目标命名空间（*`role`、`warehouse`、`table_name` 可选）。 |
| `private_key_path` / `private_key_pem` | `path` / `string` | 二选一 | `null` | RS256 密钥对认证。 |
| `load_mode` | `string` | 否 | `direct_sql` | `direct_sql`（SQL REST 批写入）或 `external_s3_stage`（传 S3 后 `COPY INTO` + `MERGE`）。 |
| `external_stage` | `string` | Stage | `null` | `external_s3_stage` 必填（1~3 段标识符 + 可选 `/prefix`，如 `@DB.PUBLIC.DR_STAGE/orders`）。 |
| `s3` | `object` | Stage | `null` | 关联外部 Stage 的统一 `s3:` 配置块（`external_s3_stage` 必填）。 |
| `max_sql_rows_per_stmt` | `usize` | 否 | `4096` | `direct_sql` 单条语句最大行数（`> 0`）。 |
| `drop_column_policy` / `require_exact_once` | — | 否 | `keep_nullable` / `false` | 目标端通用策略。 |
| `endpoint_override` / `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | 否 | `5000` / `60000` | 自定义地址、超时与统一 HTTP `tls:` 配置块。 |

### Sink 配置示例（`external_s3_stage`）

```yaml
sink:
  kind: snowflake
  account: "${ENV:SNOWFLAKE_ACCOUNT}"
  user: "${ENV:SNOWFLAKE_USER}"
  role: LOADER_ROLE
  warehouse: INGEST_WH
  database: ANALYTICS
  schema: RAW
  private_key_path: /etc/deltaring/certs/snowflake_rsa_key.p8
  load_mode: external_s3_stage
  external_stage: "@ANALYTICS.RAW.DELTARING_S3_STAGE/orders"
  s3:
    endpoint: "https://s3.us-east-1.amazonaws.com"
    bucket: "${ENV:SNOWFLAKE_STAGE_BUCKET}"
    prefix: orders
    region: us-east-1
    auth_mode: auto
    tls:
      mode: verify_full
  tls:
    mode: verify_full
```

完整模板：[`examples/jobs/pg_to_snowflake.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_snowflake.yaml)。
