# ClickHouse (`kind: clickhouse`)

Pure-Rust HTTPS `FORMAT ArrowStream` ClickHouse connector that maps DBSP Z-set `+1 / -1` streams directly into `CollapsingMergeTree` / `VersionedCollapsingMergeTree` / `ReplacingMergeTree` with zero HashMap compaction and automatic DDL evolution.

---

## Capabilities

| Feature | Source | Sink |
| :--- | :--- | :--- |
| Supported `read_mode` | `full_snapshot`, `incremental_batch` | — |
| Supported `write_mode` | — | `upsert` *(non-`merge_tree`)*, `append`, `overwrite_table` *(batch only)* |
| Commit Guarantee | — | `IdempotentReplay` (via `insert_deduplication_token` & `non_replicated_deduplication_window`) |
| Partial Column Update | — | No (full-row Z-set stream) |
| Online DDL | Schema introspection | Auto `CREATE TABLE IF NOT EXISTS` & `ALTER TABLE` |

---

## Choosing a ClickHouse Table Engine (`sink.engine`)

| `sink.engine` | Best For | Recommended Query Pattern |
| :--- | :--- | :--- |
| `replacing_merge_tree` *(default)* | Key-based latest-state sync with `_version` and `_is_deleted` logical delete flag | `SELECT ... FROM tbl FINAL WHERE _is_deleted = 0` |
| `collapsing_merge_tree` | High-frequency `UPDATE`/`DELETE` CDC mapped zero-HashMap to `sign` (`+1`/`-1`) | `SELECT ... FROM tbl FINAL` or `SUM(amount * sign)` |
| `versioned_collapsing_merge_tree` | Same as above with monotonic `_version` ordering | `SELECT ... FROM tbl FINAL` |
| `merge_tree` | Append-only logs / event streams (`write_mode: append`) | `SELECT ... FROM tbl` |

> Keep default `non_replicated_deduplication_window: 1000` on standalone non-replicated tables so crash retries deduplicate automatically.

---

## Source Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `endpoints` | `list<string>` | Yes | — | One or more HTTP/HTTPS ClickHouse endpoints (failover supported). |
| `database` | `string` | Yes | — | Source database name. |
| `user` | `string` | No | `default` | Login user. |
| `password` | `string` | No | `null` | Login password (use `${ENV:CH_PASSWORD}`). |
| `use_final` | `bool` | No | `false` | Append `FINAL` to `SELECT` queries for deduplicated reads. |
| `batch_size` | `usize` | No | `4096` | Rows per Arrow batch. |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | No | `5000` / `30000` | HTTP timeouts and unified HTTP `tls:` block. |

---

## Sink Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `endpoints` | `list<string>` | Yes | — | ClickHouse HTTP/HTTPS endpoints. |
| `database` | `string` | Yes | — | Target database name. |
| `table_name` | `string` | No | source table | Override target table name (single-table jobs only). |
| `user` / `password` | `string` | No | `default` / `null` | Credentials (`${ENV:CH_PASSWORD}`). |
| `engine` | `string` | No | `replacing_merge_tree` | `replacing_merge_tree` \| `collapsing_merge_tree` \| `versioned_collapsing_merge_tree` \| `merge_tree`. |
| `sign_column` | `string` | No | `sign` | Sign column for collapsing engines (`+1`/`-1`). |
| `version_column` | `string` | No | `_version` | Monotonic version column. |
| `is_deleted_column` | `string` | No | `_is_deleted` | Logical delete column for `replacing_merge_tree`. |
| `order_by` | `list<string>` | No | source PK | Explicit `ORDER BY (...)` tuple for auto-DDL. |
| `non_replicated_deduplication_window` | `u64` | No | `1000` | Token dedup window applied on non-replicated table creation. |
| `drop_column_policy` / `require_exact_once` | — | No | `keep_nullable` / `false` | Standard sink guards. |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | No | `5000` / `30000` | HTTP timeouts and unified HTTP `tls:` block. |

### Sink YAML Example

```yaml
sink:
  kind: clickhouse
  endpoints:
    - "https://ch-node1.internal:8443"
    - "https://ch-node2.internal:8443"
  database: analytics
  user: "${ENV:CH_USER}"
  password: "${ENV:CH_PASSWORD}"
  engine: collapsing_merge_tree
  sign_column: sign
  non_replicated_deduplication_window: 1000
  tls:
    mode: verify_full
```

See full template: [`examples/jobs/mysql_to_clickhouse.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/mysql_to_clickhouse.yaml).
