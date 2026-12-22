# ClickHouse（`kind: clickhouse`）

纯 Rust HTTPS `FORMAT ArrowStream` ClickHouse 连接器，将 DBSP Z-set `+1 / -1` 变更流零哈希表直映到 `CollapsingMergeTree` / `VersionedCollapsingMergeTree` / `ReplacingMergeTree`，并支持自动建表与在线列演进。

---

## 核心能力

| 维度 | Source（源端） | Sink（目标端） |
| :--- | :--- | :--- |
| 支持的 `read_mode` | `full_snapshot`、`incremental_batch` | — |
| 支持的 `write_mode` | — | `upsert` *（非 `merge_tree`）*、`append`、`overwrite_table` *（仅批模式）* |
| 交付等级 | — | `IdempotentReplay`（基于 `insert_deduplication_token` 与去重窗口） |
| 局部列更新 | — | 否（全行 Z-set 流写入） |
| 在线 DDL | 自动反射表结构 | 自动 `CREATE TABLE IF NOT EXISTS` 与 `ALTER TABLE` |

---

## 表引擎选型（`sink.engine`）

| `sink.engine` | 适用场景 | 推荐查询写法 |
| :--- | :--- | :--- |
| `replacing_merge_tree` *（默认）* | 按主键覆盖更新，并通过 `_version` 与 `_is_deleted` 表达逻辑删除 | `SELECT ... FROM tbl FINAL WHERE _is_deleted = 0` |
| `collapsing_merge_tree` | 高频 `UPDATE`/`DELETE` 实时同步（`+1`/`-1` 直映 `sign` 列） | `SELECT ... FROM tbl FINAL` 或 `SUM(amount * sign)` |
| `versioned_collapsing_merge_tree` | 同上，额外携带单调 `_version` 保证乱序收敛 | `SELECT ... FROM tbl FINAL` |
| `merge_tree` | 纯追加日志 / 事件流（配合 `write_mode: append`） | `SELECT ... FROM tbl` |

> 单机非复制表建议保持默认 `non_replicated_deduplication_window: 1000`，确保重启重试时自动按令牌去重。

---

## Source 参数表

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `endpoints` | `list<string>` | 是 | — | 一个或多个 HTTP/HTTPS 节点地址（支持故障切换）。 |
| `database` | `string` | 是 | — | 源库名。 |
| `user` | `string` | 否 | `default` | 登录用户名。 |
| `password` | `string` | 否 | `null` | 登录密码（请使用 `${ENV:CH_PASSWORD}`）。 |
| `use_final` | `bool` | 否 | `false` | 读取时追加 `FINAL` 获取合并后最新状态。 |
| `batch_size` | `usize` | 否 | `4096` | 单批 Arrow 行数。 |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | 否 | `5000` / `30000` | HTTP 超时与统一 HTTP `tls:` 配置块。 |

---

## Sink 参数表

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `endpoints` | `list<string>` | 是 | — | ClickHouse HTTP/HTTPS 节点列表。 |
| `database` | `string` | 是 | — | 目标库名。 |
| `table_name` | `string` | 否 | 同源表名 | 覆写目标表名（仅单表作业）。 |
| `user` / `password` | `string` | 否 | `default` / `null` | 认证凭据（`${ENV:CH_PASSWORD}`）。 |
| `engine` | `string` | 否 | `replacing_merge_tree` | `replacing_merge_tree` \| `collapsing_merge_tree` \| `versioned_collapsing_merge_tree` \| `merge_tree`。 |
| `sign_column` | `string` | 否 | `sign` | 折叠表引擎的符号列名（`+1`/`-1`）。 |
| `version_column` | `string` | 否 | `_version` | 单调版本列名。 |
| `is_deleted_column` | `string` | 否 | `_is_deleted` | `replacing_merge_tree` 逻辑删除标记列名。 |
| `order_by` | `list<string>` | 否 | 同源主键 | 自动建表时的显式 `ORDER BY (...)` 列。 |
| `non_replicated_deduplication_window` | `u64` | 否 | `1000` | 非复制表自动建表时的去重窗口大小。 |
| `drop_column_policy` / `require_exact_once` | — | 否 | `keep_nullable` / `false` | 目标端通用策略。 |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | 否 | `5000` / `30000` | HTTP 超时与统一 HTTP `tls:` 配置块。 |

### Sink 配置示例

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

完整模板：[`examples/jobs/mysql_to_clickhouse.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/mysql_to_clickhouse.yaml)。
