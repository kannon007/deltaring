# Apache Doris 与 StarRocks（`kind: doris` / `kind: starrocks`）

纯 Rust 两阶段（`TwoPhase`）Stream Load 目标端与 MySQL 协议并行批读源端，支持多 FE 自动故障切换、零哈希表 `__op` 列直写以及按日/月滚动分区自动管理。

---

## 核心能力

| 维度 | Source（源端） | Sink（目标端） |
| :--- | :--- | :--- |
| 支持的 `read_mode` | `full_snapshot`、`incremental_batch` | — |
| 支持的 `write_mode` | — | `upsert`、`append` *（2PC 下拒绝带数据行的 `overwrite_table`；0 行 `overwrite_table` 执行延迟 `TRUNCATE`）* |
| 交付等级 | — | `TwoPhase`（两阶段 Stream Load） |
| 局部列更新 | — | 否（仅整行 Upsert） |
| 在线 DDL 与分区 | 通过 FE MySQL 反射结构 | 自动建表/加列 + `partition_by_date` 动态预建与过期清理 |

---

## 前置准备

- 为目标同步账号授予 `SELECT`、`LOAD`、`CREATE`、`ALTER` 权限。
- 配置 `fe_http_addr`（如 `https://fe1.internal:8030`）与备节点 `failover_fe_http_addrs` 实现多 FE 故障切换，同时建议配置 `fe_mysql_port: 9030` 用于 `DESCRIBE` 反射与动态分区管理。

---

## Source 参数表

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `fe_mysql_addr` | `string` | 是 | — | FE MySQL 协议地址（`host:9030`）。 |
| `failover_fe_mysql_addrs` | `list<string>` | 否 | `[]` | 备 FE MySQL 地址列表。 |
| `user` | `string` | 是 | — | 登录用户名。 |
| `password` | `string` | 否 | `null` | 登录密码（`${ENV:DORIS_PASSWORD}`）。 |
| `database` | `string` | 是 | — | 源库名。 |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | 否 | `5000` / `30000` | TCP 超时与统一 TCP `tls:` 配置块。 |

---

## Sink 参数表

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `fe_http_addr` | `string` | 是 | — | 主 FE Stream Load HTTP/HTTPS 地址（`https://fe1:8030`）。 |
| `failover_fe_http_addrs` | `list<string>` | 否 | `[]` | 备 FE 地址列表（协议头须与 `tls.mode` 一致）。 |
| `fe_mysql_port` | `u16` | 否 | `null` | FE MySQL 端口（`9030`），用于表结构反射与分区维护。 |
| `failover_fe_mysql_addrs` | `list<string>` | 否 | `[]` | 备 FE MySQL 地址列表。 |
| `user` / `password` / `database` | `string` | 是* | — | 认证凭据（*`password` 可选）与目标库名。 |
| `table_name` | `string` | 否 | 同源表名 | 覆写目标表名（仅单表作业）。 |
| `partition_by_date` | `object` | 否 | `null` | 动态日期分区：`{ column, granularity: day \| month, precreate_units (3), retention_units? }`。 |
| `drop_column_policy` / `require_exact_once` | — | 否 | `keep_nullable` / `false` | 目标端通用策略。 |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | 否 | `5000` / `30000` | HTTP 超时与统一 HTTP `tls:` 配置块。 |

### Sink 配置示例

```yaml
sink:
  kind: doris              # 或 starrocks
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

完整模板：[`examples/jobs/mysql_to_doris.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/mysql_to_doris.yaml)。
