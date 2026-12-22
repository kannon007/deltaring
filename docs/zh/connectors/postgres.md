# PostgreSQL（`kind: postgres`）

纯 Rust 同步 PostgreSQL v3 协议连接器，支持并发 `COPY BINARY` / `COPY TEXT` 全量拉取、`pgoutput` 逻辑复制 CDC，以及基于 `SingleTxnLedger` 或 `Prepared2Pc` 的事务写入。

原生适配 **PostgreSQL 12–17**、**AWS RDS / Aurora**、**阿里云 RDS / PolarDB**、**Supabase**、**Neon** 与 **openGauss**。

---

## 核心能力

| 维度 | Source（源端） | Sink（目标端） |
| :--- | :--- | :--- |
| 支持的 `read_mode` | `full_snapshot`、`incremental_batch`、`snapshot_then_cdc`、`cdc_only` | — |
| 支持的 `write_mode` | — | `upsert`、`append`、`overwrite_table` *（仅批模式）* |
| 交付等级 | — | `SingleTxnLedger`（有主键 `IdempotentReplay` / 无主键 `AtLeastOnce`）或 `prepared_2pc`（`TwoPhase`） |
| 局部列更新 | — | 支持 |
| 在线 DDL（建表 / 加列） | 自动发现表结构与分区表归并 | 支持（含长尾扩展类型与 `ARRAY` 数组写入） |

---

## 前置准备（源端 CDC）

1. 在 `postgresql.conf` 中开启逻辑复制（需重启实例）：
   ```ini
   wal_level = logical
   max_replication_slots = 8
   max_wal_senders = 8
   ```
2. 创建最小权限只读复制账号：
   ```sql
   CREATE ROLE deltaring WITH LOGIN REPLICATION PASSWORD '<strong-password>';
   GRANT USAGE ON SCHEMA public TO deltaring;
   GRANT SELECT ON ALL TABLES IN SCHEMA public TO deltaring;
   ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO deltaring;
   ```
   *（AWS RDS/Aurora 请为账号授予 `rds_replication` 角色，`deltaring doctor` 会自动校验。）*
3. 设置 `REPLICA IDENTITY FULL`（建议开启，保证 `UPDATE`/`DELETE` 携带完整旧行）、Publication 与逻辑复制槽：
   ```sql
   ALTER TABLE public.orders REPLICA IDENTITY FULL;
   CREATE PUBLICATION orders_pub FOR TABLE public.orders, public.order_items;
   SELECT pg_create_logical_replication_slot('deltaring_orders_slot', 'pgoutput');
   ```

---

## Source 参数表

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `host` | `string` | 是 | — | PostgreSQL 主机名或 IP。 |
| `port` | `u16` | 否 | `5432` | TCP 端口（支持数字或字符串）。 |
| `user` | `string` | 是 | — | 登录角色名。 |
| `password` | `string` | 否 | `null` | 密码（请使用 `${ENV:PG_PASSWORD}`，严格校验 SCRAM-SHA-256 双向签名）。 |
| `database` | `string` | 是 | — | 数据库名。 |
| `slot_name` | `string` | 流模式 | `null` | 逻辑复制槽名（`snapshot_then_cdc` / `cdc_only` 必填）。 |
| `publication` | `string` | 流模式 | `null` | Publication 名称（流模式必填）。 |
| `create_slot` | `bool` | 否 | `false` | 槽不存在时是否自动创建（生产建议保持 `false`）。 |
| `flavor` | `string` | 否 | `auto` | 云数据库预设：`auto` \| `postgres` \| `rds` \| `polardb` \| `supabase` \| `neon` \| `opengauss`。 |
| `startup_options` | `string` | 否 | `null` | 启动附加参数（如 Neon 填 `"endpoint=ep-cool"`）。 |
| `streaming_v2` | `bool` | 否 | `true` | 启用 `pgoutput` v2 流式大事务支持。 |
| `fold_partitioned_tables` | `bool` | 否 | `true` | 将声明式子分区表变更自动归并到主表。 |
| `heartbeat_interval_ms` | `u64` | 否 | `30000` | Standby 心跳汇报间隔（毫秒）。 |
| `connect_timeout_ms` | `u64` | 否 | `5000` | 连接超时（毫秒，`> 0`）。 |
| `io_timeout_ms` | `u64` | 否 | `10000` | 读写超时（毫秒，`> 0`）。 |
| `tls` | `object` | 否 | `null` | 统一 TCP `tls:` 配置块（`disable` \| `prefer` \| `require` \| `verify_ca` \| `verify_full`）。 |

### Source 配置示例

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

## Sink 参数表

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `host`、`port`、`user`、`password`、`database` | — | 是* | `5432` | 目标 PostgreSQL 连接信息（*`password` 可选）。 |
| `target_namespace` | `string` | 否 | 同源 schema | 覆写目标 Schema 名称。 |
| `table_name` | `string` | 否 | 同源表名 | 覆写目标表名（仅单表作业）。 |
| `commit_mode` | `string` | 否 | `single_txn_ledger` | `single_txn_ledger` 或 `prepared_2pc`（需目标库配置 `max_prepared_transactions > 0`）。 |
| `flavor` | `string` | 否 | `auto` | 云数据库预设（同源端枚举）。 |
| `startup_options` | `string` | 否 | `null` | 可选启动参数。 |
| `drop_column_policy` | `string` | 否 | `keep_nullable` | `keep_nullable` \| `drop_column` \| `fail`。 |
| `require_exact_once` | `bool` | 否 | `false` | 设为 `true` 时拒绝无主键 `single_txn_ledger`（`AtLeastOnce`）。 |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | 否 | `5000` / `10000` | 标准 TCP 超时与 `tls:` 配置。 |

### Sink 配置示例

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

完整生产模板：[`examples/jobs/pg_to_iceberg_tls.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_iceberg_tls.yaml)。
