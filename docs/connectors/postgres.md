# PostgreSQL (`kind: postgres`)

Pure-Rust synchronous PostgreSQL v3 wire connector supporting parallel `COPY BINARY` / `COPY TEXT` snapshots, `pgoutput` logical replication CDC, and transactional `SingleTxnLedger` / `Prepared2Pc` sinks.

Natively supports **PostgreSQL 12–17**, **AWS RDS / Aurora**, **Alibaba Cloud RDS / PolarDB**, **Supabase**, **Neon**, and **openGauss**.

---

## Capabilities

| Feature | Source | Sink |
| :--- | :--- | :--- |
| Supported `read_mode` | `full_snapshot`, `incremental_batch`, `snapshot_then_cdc`, `cdc_only` | — |
| Supported `write_mode` | — | `upsert`, `append`, `overwrite_table` *(batch only)* |
| Commit Guarantee | — | `SingleTxnLedger` (`IdempotentReplay` keyed / `AtLeastOnce` keyless) or `prepared_2pc` (`TwoPhase`) |
| Partial Column Update | — | Yes |
| Online DDL (`CREATE`/`ALTER`) | Schema discovery & partitioned-table folding | Yes (incl. long-tail types & `ARRAY` literals) |

---

## Prerequisites (Source CDC)

1. Enable logical replication in `postgresql.conf`:
   ```ini
   wal_level = logical
   max_replication_slots = 8
   max_wal_senders = 8
   ```
2. Create a least-privilege role (no write permissions needed on source tables):
   ```sql
   CREATE ROLE deltaring WITH LOGIN REPLICATION PASSWORD '<strong-password>';
   GRANT USAGE ON SCHEMA public TO deltaring;
   GRANT SELECT ON ALL TABLES IN SCHEMA public TO deltaring;
   ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO deltaring;
   ```
   *(On AWS RDS/Aurora, grant `rds_replication` to the role; `deltaring doctor` verifies this automatically.)*
3. Configure `REPLICA IDENTITY FULL` (recommended for exact before-images on `UPDATE`/`DELETE`), a publication, and a slot:
   ```sql
   ALTER TABLE public.orders REPLICA IDENTITY FULL;
   CREATE PUBLICATION orders_pub FOR TABLE public.orders, public.order_items;
   SELECT pg_create_logical_replication_slot('deltaring_orders_slot', 'pgoutput');
   ```

---

## Source Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `host` | `string` | Yes | — | PostgreSQL hostname or IP. |
| `port` | `u16` | No | `5432` | TCP port (accepts number or string). |
| `user` | `string` | Yes | — | Login role name. |
| `password` | `string` | No | `null` | Password (use `${ENV:PG_PASSWORD}`; SCRAM-SHA-256 mutual auth verified). |
| `database` | `string` | Yes | — | Database name. |
| `slot_name` | `string` | Stream | `null` | Logical replication slot name (required for `snapshot_then_cdc` / `cdc_only`). |
| `publication` | `string` | Stream | `null` | Publication name (required for streaming modes). |
| `create_slot` | `bool` | No | `false` | Create slot automatically if absent (keep `false` in production). |
| `flavor` | `string` | No | `auto` | Cloud/engine preset: `auto` \| `postgres` \| `rds` \| `polardb` \| `supabase` \| `neon` \| `opengauss`. |
| `startup_options` | `string` | No | `null` | PostgreSQL startup `options` parameter (e.g. `"endpoint=ep-cool"` for Neon). |
| `streaming_v2` | `bool` | No | `true` | Enable `pgoutput` protocol v2 streaming transactions (`streaming=on`). |
| `fold_partitioned_tables` | `bool` | No | `true` | Fold PostgreSQL declarative partition children into parent table events. |
| `heartbeat_interval_ms` | `u64` | No | `30000` | Standby status update heartbeat interval in ms. |
| `connect_timeout_ms` | `u64` | No | `5000` | Connection timeout in ms (`> 0`). |
| `io_timeout_ms` | `u64` | No | `10000` | Socket read/write timeout in ms (`> 0`). |
| `tls` | `object` | No | `null` | Unified TCP `tls:` block (`disable` \| `prefer` \| `require` \| `verify_ca` \| `verify_full`). |

### Source YAML Example

```yaml
source:
  kind: postgres
  host: "${ENV:PG_HOST}"
  port: 5432
  user: "${ENV:PG_USER}"
  password: "${ENV:PG_PASSWORD}"
  database: "${ENV:PG_DATABASE}"
  flavor: rds
  slot_name: deltaring_orders_slot
  publication: orders_pub
  create_slot: false
  streaming_v2: true
  tls:
    mode: verify_full
    ca_cert_path: /etc/deltaring/certs/pg-ca.pem
```

---

## Sink Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `host`, `port`, `user`, `password`, `database` | — | Yes* | `5432` | Target PostgreSQL connection (*`password` optional). |
| `target_namespace` | `string` | No | source schema | Override target PostgreSQL schema name. |
| `table_name` | `string` | No | source table | Override target table name (single-table jobs only). |
| `commit_mode` | `string` | No | `single_txn_ledger` | `single_txn_ledger` or `prepared_2pc` (requires `max_prepared_transactions > 0`). |
| `flavor` | `string` | No | `auto` | Cloud/engine preset (same values as Source). |
| `startup_options` | `string` | No | `null` | Optional startup `options` parameter. |
| `drop_column_policy` | `string` | No | `keep_nullable` | `keep_nullable` \| `drop_column` \| `fail`. |
| `require_exact_once` | `bool` | No | `false` | Reject `AtLeastOnce` keyless `single_txn_ledger` runs during preflight. |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | No | `5000` / `10000` | Standard TCP timeouts and `tls:` block. |

### Sink YAML Example

```yaml
sink:
  kind: postgres
  host: "${ENV:TARGET_PG_HOST}"
  port: 5432
  user: "${ENV:TARGET_PG_USER}"
  password: "${ENV:TARGET_PG_PASSWORD}"
  database: analytics
  target_namespace: ods
  commit_mode: single_txn_ledger
  tls:
    mode: verify_full
```

See the full template: [`examples/jobs/pg_to_iceberg_tls.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_iceberg_tls.yaml).
