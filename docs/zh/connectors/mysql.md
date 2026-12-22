# MySQL 与 MariaDB（`kind: mysql`）

纯 Rust 同步 MySQL 协议与二进制 Row-based Binlog 连接器，直接将 Binlog 字节流解码为 Apache Arrow 列式数组，零中间文本转换开销。

自动识别 **MySQL 5.7 / 8.0 / 8.4**、**MariaDB 10 / 11**（`domain-server-seq` GTID）、**TiDB**、**OceanBase** 与 **阿里云 PolarDB MySQL**。

---

## 核心能力

| 维度 | Source（源端） | Sink（目标端） |
| :--- | :--- | :--- |
| 支持的 `read_mode` | `full_snapshot`、`incremental_batch`、`snapshot_then_cdc`、`cdc_only` | — |
| 支持的 `write_mode` | — | `upsert`、`append`、`overwrite_table` *（仅批模式）* |
| 交付等级 | — | `single_txn_ledger`（有主键 `IdempotentReplay` / 无主键 `AtLeastOnce`）或 `xa_2pc`（`TwoPhase`） |
| 局部列更新 | — | 支持 |
| 在线 DDL | 在线 DDL 跟踪 + 自动过滤 `gh-ost`/`pt-osc` 影子表 | 支持（小数位 `> 30` 自动安全映射为 `VARCHAR(64)`） |

---

## 前置准备（源端 CDC）

1. 在 `my.cnf` 中启用完整行镜像 Binlog 与 GTID：
   ```ini
   server-id = 1
   log-bin = mysql-bin
   binlog_format = ROW
   binlog_row_image = FULL
   gtid_mode = ON
   enforce_gtid_consistency = ON
   ```
2. 创建最小权限复制账号：
   ```sql
   CREATE USER 'deltaring'@'%' IDENTIFIED BY '<strong-password>';
   GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'deltaring'@'%';
   FLUSH PRIVILEGES;
   ```
3. 为每个 DeltaRing 进程分配唯一的 `source.server_id`，并保持 `use_gtid: true` 以支持主从切换自动续传。

---

## Source 参数表

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `host` | `string` | 是 | — | MySQL 主机名或 IP。 |
| `port` | `u16` | 否 | `3306` | TCP 端口（支持数字或字符串）。 |
| `user` | `string` | 是 | — | 登录用户名。 |
| `password` | `string` | 否 | `null` | 登录密码（请使用 `${ENV:MYSQL_PASSWORD}`）。 |
| `database` | `string` | 否 | `null` | 默认库名（也可配合 `tables:` 过滤）。 |
| `server_id` | `u32` | 否 | `1001` | 每个同步进程唯一的复制 `server_id`。 |
| `use_gtid` | `bool` | 否 | `true` | 开启 GTID（兼容 MySQL 与 MariaDB）位点续传。 |
| `failover_endpoints` | `list<string>` | 否 | `[]` | 备节点地址列表（`host:port`），断连时按序切换。 |
| `max_failover_attempts` | `u32` | 否 | `3` | 故障切换最大重试次数。 |
| `failover_backoff_ms` | `u64` | 否 | `500` | 故障切换基础退避时间（毫秒）。 |
| `shadow_table_patterns` | `list<string>` | 否 | `["_*_gho","_*_ghc","_*_del","_*_new","_*_old"]` | 自动忽略在线变更工具生成的影子表。 |
| `connect_timeout_ms` | `u64` | 否 | `5000` | 连接超时（毫秒，`> 0`）。 |
| `io_timeout_ms` | `u64` | 否 | `10000` | 读写超时（毫秒，`> 0`）。 |
| `tls` | `object` | 否 | `null` | 统一 TCP `tls:` 配置块。 |

### Source 配置示例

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

## Sink 参数表

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `host`、`port`、`user`、`password`、`database` | — | 是* | `3306` | 目标 MySQL 连接信息（*`password` 与 `database` 可选）。 |
| `target_namespace` | `string` | 否 | 同源库名 | 覆写目标库名。 |
| `table_name` | `string` | 否 | 同源表名 | 覆写目标表名（仅单表作业）。 |
| `commit_mode` | `string` | 否 | `single_txn_ledger` | `single_txn_ledger` 或 `xa_2pc`（原生并发 XA 两阶段提交）。 |
| `drop_column_policy` | `string` | 否 | `keep_nullable` | `keep_nullable` \| `drop_column` \| `fail`。 |
| `require_exact_once` | `bool` | 否 | `false` | 设为 `true` 时拒绝无主键 `single_txn_ledger`（`AtLeastOnce`）。 |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | 否 | `5000` / `10000` | 标准 TCP 超时与 `tls:` 配置。 |

### Sink 配置示例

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

完整模板：[`examples/jobs/mysql_to_clickhouse.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/mysql_to_clickhouse.yaml) 与 [`examples/jobs/mysql_to_doris.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/mysql_to_doris.yaml)。
