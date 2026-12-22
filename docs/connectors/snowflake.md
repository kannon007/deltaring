# Snowflake (`kind: snowflake`)

Pure-Rust Snowflake SQL REST API v2 connector with RS256 key-pair JWT authentication, supporting `direct_sql` batched ingestion and high-throughput `external_s3_stage` (`COPY INTO` + `MERGE INTO` using pure-Rust gzip/Parquet uploads).

---

## Capabilities

| Feature | Source | Sink |
| :--- | :--- | :--- |
| Supported `read_mode` | `full_snapshot`, `incremental_batch` *(requires `watermark_column`)* | — |
| Supported `write_mode` | — | `upsert` *(keyed)*, `append`, `overwrite_table` *(batch only)* |
| Commit Guarantee | — | `IdempotentReplay` (deterministic `requestId` + ledger/MERGE) |
| Partial Column Update | — | No |
| Online DDL | SQL REST metadata | Auto `CREATE TABLE` & `ALTER TABLE` |

---

## Prerequisites

- Assign an RSA public key to the Snowflake service user (`ALTER USER svc_deltaring SET RSA_PUBLIC_KEY='...'`) and supply the PKCS#8 private key via `private_key_path` or `private_key_pem` (`${ENV:...}`).
- For `load_mode: external_s3_stage`, create an external S3 stage pointing at the bucket configured in `sink.s3`.

---

## Source Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `account` | `string` | Yes | — | Snowflake account identifier (`[A-Za-z0-9._-]+`, e.g. `orgname-acct` or `xy12345.us-east-1.aws`). |
| `user` | `string` | Yes | — | Snowflake username. |
| `role` / `warehouse` | `string` | No | `null` | Optional Snowflake role and compute warehouse. |
| `database` | `string` | Yes | — | Source database name. |
| `schema` | `string` | No | `PUBLIC` | Source schema name. |
| `table` | `string` | No | `null` | Single-table scope (or filter multiple tables via `tables:`). |
| `private_key_path` / `private_key_pem` | `path` / `string` | One of | `null` | RSA PKCS#8 private key for RS256 JWT (use `${ENV:...}` for PEM). |
| `watermark_column` | `string` | Inc. | `null` | Required for `read_mode: incremental_batch`. |
| `pk_columns` | `list<string>` | No | `[]` | Optional logical PK columns. |
| `split_rows` | `usize` | No | `100000` | Target rows per read split (`> 0`). |
| `endpoint_override` | `string` | No | `https://<account>.snowflakecomputing.com` | Custom base URL (PrivateLink / test server). |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | No | `5000` / `60000` | HTTP timeouts and unified HTTP `tls:` block. |

---

## Sink Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `account` / `user` / `database` / `schema` | `string` | Yes* | `schema: PUBLIC` | Connection & target namespace (*`role`, `warehouse`, `table_name` optional). |
| `private_key_path` / `private_key_pem` | `path` / `string` | One of | `null` | RS256 key-pair authentication. |
| `load_mode` | `string` | No | `direct_sql` | `direct_sql` (SQL REST multi-row staging) or `external_s3_stage` (upload Parquet to S3 + `COPY INTO` + `MERGE`). |
| `external_stage` | `string` | Stage | `null` | Required for `external_s3_stage` (1–3 identifier segments + optional `/prefix`, e.g. `@DB.PUBLIC.DR_STAGE/orders`). |
| `s3` | `object` | Stage | `null` | Unified S3 endpoint block backing `external_stage` (required for `external_s3_stage`). |
| `max_sql_rows_per_stmt` | `usize` | No | `4096` | Max rows per SQL statement in `direct_sql` mode (`> 0`). |
| `drop_column_policy` / `require_exact_once` | — | No | `keep_nullable` / `false` | Standard sink guards. |
| `endpoint_override` / `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | No | `5000` / `60000` | Custom base URL, timeouts, and unified HTTP `tls:` block. |

### Sink YAML Example (`external_s3_stage`)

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

See full template: [`examples/jobs/pg_to_snowflake.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_snowflake.yaml).
