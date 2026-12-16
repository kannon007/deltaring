# 生产连接器接入指南

本文覆盖 DeltaRing 最常用的 3 条生产同步链路所需的数据库前置参数、最小权限授权 SQL 与配置要点。

---

## 1. PostgreSQL 16 -> Apache Iceberg v2（S3 HTTPS + 自动合并）

参考模板：[examples/jobs/pg_to_iceberg_tls.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_iceberg_tls.yaml)

### PostgreSQL 前置准备

1. 在 `postgresql.conf` 中开启逻辑复制（需重启数据库）：
   ```ini
   wal_level = logical
   max_replication_slots = 8
   max_wal_senders = 8
   ```
2. 创建最小权限同步账号（源表只需只读与复制权限，不需要任何写权限）：
   ```sql
   CREATE ROLE deltaring WITH LOGIN REPLICATION PASSWORD '<strong-password>';
   GRANT USAGE ON SCHEMA public TO deltaring;
   GRANT SELECT ON ALL TABLES IN SCHEMA public TO deltaring;
   ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO deltaring;
   ```
3. 配置 `REPLICA IDENTITY FULL`、Publication 与逻辑复制槽：
   ```sql
   ALTER TABLE public.orders REPLICA IDENTITY FULL;
   CREATE PUBLICATION orders_pub FOR TABLE public.orders, public.order_items;
   SELECT pg_create_logical_replication_slot('deltaring_orders_slot', 'pgoutput');
   ```
   > 为什么需要 `REPLICA IDENTITY FULL`？保证 `UPDATE` / `DELETE` 日志携带完整旧值和外部 TOAST 列，使 DeltaRing 能够直接生成精确的 Iceberg v2 Equality Delete，无需回查源库。
   > 生产环境建议保持 `create_slot: false`（默认值），由 DBA 显式提前建槽。

### S3 与碎文件合并说明

- S3 写入基于 Keep-Alive 连接池 HTTPS SigV4，并通过 `If-None-Match` 条件写（`412` CAS）原子提交 Iceberg v2 元数据。
- 可在 `job.yaml` 中开启 `compact:` 自动触发合并，或用 `cron` / `systemd` 定时器运行 `deltaring compact job.yaml --target-file-mb 128 --keep-snapshots 5 --gc-orphans`——全程无需 Spark 或 JVM。

---

## 2. MySQL 8.0 / PostgreSQL -> ClickHouse 24+

参考模板：[examples/jobs/mysql_to_clickhouse.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/mysql_to_clickhouse.yaml)

### MySQL 8.0 前置准备

1. 在 `my.cnf` 中启用完整行镜像 Binlog 与 GTID：
   ```ini
   server-id = 1
   log-bin = mysql-bin
   binlog_format = ROW
   binlog_row_image = FULL
   gtid_mode = ON
   enforce_gtid_consistency = ON
   ```
2. 授予最小同步与复制权限：
   ```sql
   CREATE USER 'deltaring'@'%' IDENTIFIED BY '<strong-password>';
   GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'deltaring'@'%';
   FLUSH PRIVILEGES;
   ```
3. 每个 DeltaRing 进程分配唯一的 `source.server_id`，并保持 `use_gtid: true`，主从切换后可自动按 GTID 续传。

### ClickHouse 表引擎选择

DeltaRing 通过原生 `FORMAT ArrowStream` HTTP/HTTPS 直写 ClickHouse，并自动执行 `CREATE TABLE IF NOT EXISTS` 与在线 `ALTER TABLE` 演进：

| `sink.engine` | 适用场景 | 推荐查询方式 |
| :--- | :--- | :--- |
| `collapsing_merge_tree` | 高频 `UPDATE`/`DELETE` 实时同步（DeltaRing 将 Z-set `+1`/`-1` 零哈希表直映 `sign` 列） | `SELECT ... FROM tbl FINAL` 或 `SUM(amount * sign)` |
| `versioned_collapsing_merge_tree` | 同上，额外携带单调 `_version` 保证顺序 | `SELECT ... FROM tbl FINAL` |
| `replacing_merge_tree` | 基于主键覆盖更新，并通过 `_version` 与 `_is_deleted` 标记逻辑删除 | `SELECT ... FROM tbl FINAL WHERE _is_deleted = 0` |
| `merge_tree` | 纯追加日志/事件流（配合 `write_mode: append`） | 直接 `SELECT` |

单机非复制表请保持默认 `non_replicated_deduplication_window: 1000`，确保重启重试时 `insert_deduplication_token` 自动去重生效。

---

## 3. MySQL 8.0 -> Apache Doris / StarRocks

参考模板：[examples/jobs/mysql_to_doris.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/mysql_to_doris.yaml)

### Doris / StarRocks 前置准备

- 为目标库同步账号授予 `SELECT`、`LOAD`、`CREATE`、`ALTER` 权限。
- 填写 `fe_http_addr`（如 `https://doris-fe1.internal:8030`）与备节点 `failover_fe_http_addrs` 实现多 FE 自动故障切换，填写 `fe_mysql_port`（`9030`）用于实时 `DESCRIBE` 表结构反射与动态日期分区管理。
- DeltaRing 通过两阶段（`TwoPhase`）Stream Load 将 CDC 变更零哈希表直映 `__op` 列——单进程复用 1 条 Binlog 连接即可同时同步 200+ 张表，无需 JVM 与 Flink 集群，并通过 `limits.resource_guard.max_rss_bytes` 严格封顶物理内存。
- 配置 `partition_by_date`（`granularity: day | month`、`precreate_units`、`retention_units`）即可由 DeltaRing 自动预建并清理按日/月滚动分区。

---

## 4. 其他生产模板

- **Kafka（TLS + SASL SCRAM-SHA-256）-> PostgreSQL 2PC + `C2` 脱敏**：[examples/jobs/kafka_to_postgres.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/kafka_to_postgres.yaml)
- **MongoDB 7（官方驱动独立 Sidecar + TLS）-> Iceberg v2**：[examples/jobs/mongo_to_iceberg.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/mongo_to_iceberg.yaml)
- **PostgreSQL -> PostgreSQL（SQL 转换 + HTTPS 微批外呼 + `C1` 对账）**：[examples/jobs/pg_reconcile_and_shadow.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_reconcile_and_shadow.yaml)
- **Oracle / SQL Server（ADBC + IPC Sidecar）**：使用 `kind: oracle` / `kind: mssql` 并配置进程隔离限制 `sidecar_limits`，协议细则见 [docs/SIDECAR_PROTOCOL.md](https://github.com/kannon007/deltaring/blob/main/docs/SIDECAR_PROTOCOL.md)。
