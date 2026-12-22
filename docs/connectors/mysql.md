# MySQL & MariaDB (`kind: mysql`)

Pure-Rust synchronous MySQL wire & binary row-based Binlog connector decoding directly into Apache Arrow columnar arrays without intermediate text conversion.

Auto-detects **MySQL 5.7 / 8.0 / 8.4**, **MariaDB 10 / 11** (`domain-server-seq` GTID), **TiDB**, **OceanBase**, and **Alibaba Cloud PolarDB MySQL**.

---

## Capabilities

| Feature | Source | Sink |
| :--- | :--- | :--- |
| Supported `read_mode` | `full_snapshot`, `incremental_batch`, `snapshot_then_cdc`, `cdc_only` | — |
| Supported `write_mode` | — | `upsert`, `append`, `overwrite_table` *(batch only)* |
| Commit Guarantee | — | `single_txn_ledger` (`IdempotentReplay` keyed / `AtLeastOnce` keyless) or `xa_2pc` (`TwoPhase`) |
| Partial Column Update | — | Yes |
| Online DDL | Online DDL tracking + `gh-ost`/`pt-osc` shadow-table filtering | Yes (`DECIMAL` scale > 30 maps safely to `VARCHAR(64)`) |

---

## Prerequisites (Source CDC)

1. Enable full-row Binlog and GTID in `my.cnf`:
   ```ini
   server-id = 1
   log-bin = mysql-bin
   binlog_format = ROW
   binlog_row_image = FULL
   gtid_mode = ON
   enforce_gtid_consistency = ON
   ```
2. Grant minimal read + replication privileges:
   ```sql
   CREATE USER 'deltaring'@'%' IDENTIFIED BY '<strong-password>';
   GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'deltaring'@'%';
   FLUSH PRIVILEGES;
   ```
3. Assign each DeltaRing process a unique `source.server_id` and keep `use_gtid: true` for automatic failover resumption.

---

## Source Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `host` | `string` | Yes | — | Primary MySQL hostname or IP. |
| `port` | `u16` | No | `3306` | TCP port (accepts number or string). |
| `user` | `string` | Yes | — | Login user name. |
| `password` | `string` | No | `null` | Login password (use `${ENV:MYSQL_PASSWORD}`). |
| `database` | `string` | No | `null` | Default database scope (can also filter via `tables:`). |
| `server_id` | `u32` | No | `1001` | Unique replication replica ID per DeltaRing process. |
| `use_gtid` | `bool` | No | `true` | Track GTID sets (MySQL & MariaDB) for failover-safe resume. |
| `failover_endpoints` | `list<string>` | No | `[]` | Ordered standby endpoints (`host:port`) for automatic reconnect. |
| `max_failover_attempts` | `u32` | No | `3` | Retry count across failover endpoints. |
| `failover_backoff_ms` | `u64` | No | `500` | Base backoff between failover retries in ms. |
| `shadow_table_patterns` | `list<string>` | No | `["_*_gho","_*_ghc","_*_del","_*_new","_*_old"]` | Ignore online schema migration shadow tables automatically. |
| `connect_timeout_ms` | `u64` | No | `5000` | Connection timeout in ms (`> 0`). |
| `io_timeout_ms` | `u64` | No | `10000` | Read/write timeout in ms (`> 0`). |
| `tls` | `object` | No | `null` | Unified TCP `tls:` block. |

### Source YAML Example

```yaml
source:
  kind: mysql
  host: "${ENV:MYSQL_HOST}"
  port: 3306
  user: "${ENV:MYSQL_USER}"
  password: "${ENV:MYSQL_PASSWORD}"
  database: shop
  server_id: 20481
  use_gtid: true
  failover_endpoints:
    - "mysql-replica-2.internal:3306"
  tls:
    mode: verify_full
    ca_cert_path: /etc/deltaring/certs/mysql-ca.pem
```

---

## Sink Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `host`, `port`, `user`, `password`, `database` | — | Yes* | `3306` | Target MySQL connection (*`password` and `database` optional). |
| `target_namespace` | `string` | No | source db | Override target MySQL database/schema. |
| `table_name` | `string` | No | source table | Override target table name (single-table jobs only). |
| `commit_mode` | `string` | No | `single_txn_ledger` | `single_txn_ledger` or `xa_2pc` (native concurrent XA 2PC). |
| `drop_column_policy` | `string` | No | `keep_nullable` | `keep_nullable` \| `drop_column` \| `fail`. |
| `require_exact_once` | `bool` | No | `false` | Reject `AtLeastOnce` keyless `single_txn_ledger` runs during preflight. |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | No | `5000` / `10000` | Standard TCP timeouts and `tls:` block. |

### Sink YAML Example

```yaml
sink:
  kind: mysql
  host: "${ENV:TARGET_MYSQL_HOST}"
  port: 3306
  user: "${ENV:TARGET_MYSQL_USER}"
  password: "${ENV:TARGET_MYSQL_PASSWORD}"
  database: analytics
  commit_mode: xa_2pc
  tls:
    mode: verify_full
```

See full templates: [`examples/jobs/mysql_to_clickhouse.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/mysql_to_clickhouse.yaml) and [`examples/jobs/mysql_to_doris.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/mysql_to_doris.yaml).
