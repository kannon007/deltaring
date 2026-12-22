# Iceberg REST Catalog (`kind: iceberg_rest`)

Pure-Rust Apache Iceberg REST Catalog client supporting **AWS Glue Iceberg REST**, **AWS S3 Tables**, **Apache Polaris**, **Lakekeeper**, **Project Nessie**, and **Unity Catalog** — with automatic OAuth2 token refresh, AWS SigV4 REST signing, and catalog-vended storage credentials.

---

## Capabilities

| Feature | Source | Sink |
| :--- | :--- | :--- |
| Supported `read_mode` | `full_snapshot`, `incremental_batch` | — |
| Supported `write_mode` | — | `append`, `overwrite_table` *(batch only; Iceberg v2 `"overwrite"` snapshot replacement)* |
| Commit Guarantee | — | `AtomicCas` (REST optimistic concurrency with 409 conflict retry) |
| Auth Modes | `none`, `bearer`, `basic`, `oauth2`, `sigv4` (`glue` / `s3tables`) | Same + `vended_credentials: true` |
| Online DDL | Uses `current_schema_id` on latest scans | Full `Rename`/`Drop`/`Add`/`Widen`/`Relax` preserving `field_id` |

> **Notes**: `IcebergRestSink` is append + batch `overwrite_table` (`supports_upsert: false`, `supports_partition_overwrite: false`). Offline `deltaring compact` rejects `kind: iceberg_rest` to prevent bypassing REST catalog metadata.

---

## Shared Catalog & Auth Options (Source & Sink)

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `uri` | `string` | Yes | — | REST Catalog base URL (`https://...` in production). |
| `warehouse` | `string` | No | `null` | Warehouse identifier passed to `/v1/config`. |
| `prefix` | `string` | No | `null` | Optional catalog route prefix override. |
| `auth_mode` | `string` | No | auto-inferred | `none` \| `bearer` \| `basic` \| `oauth2` \| `sigv4`. Auto-inferred from provided credentials if omitted. |
| `token` | `string` | Bearer | `null` | Static bearer token (`${ENV:...}`). |
| `user` / `password` | `string` | Basic | `null` | HTTP Basic credentials. |
| `oauth2_token_uri` | `string` | No | `<uri>/v1/oauth/tokens` | Custom OAuth2 token endpoint. |
| `oauth2_client_id` / `oauth2_client_secret` | `string` | OAuth2 | `null` | Required when `auth_mode: oauth2`. |
| `oauth2_scope` | `string` | No | `null` | OAuth2 scope (e.g. `PRINCIPAL_ROLE:ALL`). |
| `sigv4_service` / `sigv4_region` | `string` | No | `glue` / `us-east-1` | AWS SigV4 service (`glue` or `s3tables`) and region. |
| `vended_credentials` | `bool` | No | `false` | Request `X-Iceberg-Access-Delegation: vended-credentials` from the catalog. |
| `s3` | `object` | No | `null` | Explicit S3 storage config (may be omitted when `vended_credentials: true`). |
| `local_warehouse_dir` | `path` | No | `null` | Local storage root when catalog uses local `file://` locations. |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | No | `5000` / `30000` | HTTP timeouts and unified HTTP `tls:` block. |

---

## Source-Specific & Sink-Specific Options

| Scope | Option | Type | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| **Source** | `namespace` / `table` | `string` | `default` / **required** | Table identifier in the REST catalog. |
| **Source** | `pk_columns` / `from_snapshot_id` / `batch_size` | — | `[]` / `null` / `4096` | Optional PK metadata, incremental snapshot start, and batch size. |
| **Sink** | `target_namespace` / `table_name` | `string` | source | Target catalog namespace and table name overrides. |
| **Sink** | `partition_by` | `list<object>` | `[]` | Hidden Iceberg v2 partition specs (`identity`, `bucket[N]`, `truncate[W]`, `year`/`month`/`day`/`hour`). |
| **Sink** | `drop_column_policy` / `require_exact_once` | — | `keep_nullable` / `false` | Standard sink guards. |

### Sink YAML Example (OAuth2 + Vended Credentials)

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

See full template: [`examples/jobs/nats_to_iceberg_rest.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/nats_to_iceberg_rest.yaml).
