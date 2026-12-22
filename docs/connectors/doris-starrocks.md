# Apache Doris & StarRocks (`kind: doris` / `kind: starrocks`)

Pure-Rust Two-Phase (`2PC`) Stream Load sink and parallel MySQL-protocol FE batch reader supporting multi-FE failover, zero-HashMap `__op` CDC ingestion, and automatic rolling date partition management.

---

## Capabilities

| Feature | Source | Sink |
| :--- | :--- | :--- |
| Supported `read_mode` | `full_snapshot`, `incremental_batch` | — |
| Supported `write_mode` | — | `upsert`, `append` *(2PC rejects non-empty `overwrite_table`; 0-row `overwrite_table` executes deferred `TRUNCATE`)* |
| Commit Guarantee | — | `TwoPhase` (Stream Load 2PC) |
| Partial Column Update | — | No (full-row upsert only) |
| Online DDL & Partitions | MySQL FE schema discovery | Auto `CREATE`/`ALTER` + dynamic `partition_by_date` pre-creation & retention |

---

## Prerequisites

- Grant target user `SELECT`, `LOAD`, `CREATE`, and `ALTER` privileges on the target database.
- Provide `fe_http_addr` (e.g. `https://fe1.internal:8030`) and optional `failover_fe_http_addrs` for automatic multi-FE failover, plus `fe_mysql_port` (`9030`) for `DESCRIBE` schema introspection and dynamic date partitions.

---

## Source Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `fe_mysql_addr` | `string` | Yes | — | FE MySQL-protocol address (`host:9030`). |
| `failover_fe_mysql_addrs` | `list<string>` | No | `[]` | Backup FE MySQL addresses. |
| `user` | `string` | Yes | — | Login user. |
| `password` | `string` | No | `null` | Login password (`${ENV:DORIS_PASSWORD}`). |
| `database` | `string` | Yes | — | Source database name. |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | No | `5000` / `30000` | TCP timeouts and unified TCP `tls:` block. |

---

## Sink Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `fe_http_addr` | `string` | Yes | — | Primary FE HTTP/HTTPS Stream Load endpoint (`https://fe1:8030`). |
| `failover_fe_http_addrs` | `list<string>` | No | `[]` | Standby FE HTTP/HTTPS endpoints (must match `tls.mode` scheme). |
| `fe_mysql_port` | `u16` | No | `null` | FE MySQL port (`9030`) for schema introspection and DDL/partition management. |
| `failover_fe_mysql_addrs` | `list<string>` | No | `[]` | Standby FE MySQL addresses. |
| `user` / `password` / `database` | `string` | Yes* | — | Credentials (*`password` optional) and target database. |
| `table_name` | `string` | No | source table | Override target table name (single-table jobs only). |
| `partition_by_date` | `object` | No | `null` | Rolling date partition automation: `{ column, granularity: day \| month, precreate_units (3), retention_units? }`. |
| `drop_column_policy` / `require_exact_once` | — | No | `keep_nullable` / `false` | Standard sink guards. |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | No | `5000` / `30000` | HTTP timeouts and unified HTTP `tls:` block. |

### Sink YAML Example

```yaml
sink:
  kind: doris              # or: starrocks
  fe_http_addr: "https://doris-fe1.internal:8030"
  failover_fe_http_addrs:
    - "https://doris-fe2.internal:8030"
  fe_mysql_port: 9030
  user: "${ENV:DORIS_USER}"
  password: "${ENV:DORIS_PASSWORD}"
  database: ods_shop
  partition_by_date:
    column: created_at
    granularity: day
    precreate_units: 3
    retention_units: 90
  tls:
    mode: verify_full
```

See full template: [`examples/jobs/mysql_to_doris.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/mysql_to_doris.yaml).
