# 数据转换：SQL、隐私脱敏、Wasm 与 HTTPS 外调

可选的 `transform:` 配置块运行在 `source` 与 `sink` 之间的同一进程内，全程零序列化且支持确定性重放。

---

## `transform:` 顶层字段

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `table` | `string` | 否 | `null` | 多表作业中指定仅对某张表生效（如 `public.trades`）。 |
| `sql` | `string` | 否 | `null` | SQL 投影、过滤、`GROUP BY`、`TUMBLE`/`HOP` 窗口或双表 `JOIN`；与 `topology_pb` 互斥。 |
| `topology_pb` | `path` | 否 | `null` | 由 `deltaring compile` 预编译的 Protobuf 拓扑文件；与 `sql` 互斥。 |
| `watermark` | `object` | 否 | `null` | 事件时间水位配置（`event_time_column`、`max_out_of_orderness_ms`），零系统墙钟读取。 |
| `join_route` | `object` | 否 | `null` | 双表流式 Join 路由（`tables: [left, right]`、`target_table`），仅支持 `read_mode: cdc_only`。 |
| `privacy` | `object` | 否 | `null` | 零拷贝跨表确定性脱敏与新增列防护策略。 |
| `wasm` | `object` | 否 | `null` | 沙箱化 Arrow C ABI v2 Wasm 自定义算子（支持 `< 5 ms` `SIGHUP` 热替换）。 |
| `callout` | `object` | 否 | `null` | 有界并发微批 HTTPS 外调富化，内置 L0 缓存与死信降级。 |

`transform:` 块中必须至少配置 `sql`、`topology_pb`、`privacy`、`wasm` 或 `callout` 之一。

---

## 1. SQL、事件水位与双表流式 Join

```yaml
transform:
  table: public.trades
  sql: |
    SELECT
      symbol,
      TUMBLE_START(event_ts, INTERVAL '1' MINUTE) AS window_start,
      SUM(price * qty) AS notional
    FROM input
    WHERE qty > 0
    GROUP BY symbol, TUMBLE(event_ts, INTERVAL '1' MINUTE)
  watermark:
    event_time_column: event_ts        # 支持 Int64 或 Arrow Timestamp (s/ms/us/ns)
    max_out_of_orderness_ms: 5000      # >= 0（默认 0）
```

双表流式 Join（仅限 `read_mode: cdc_only`）通过 `join_route` 将两张源表路由到同一输出目标表：

```yaml
transform:
  join_route:
    tables: ["public.orders", "public.customers"]
    target_table: analytics.orders_enriched
  sql: |
    SELECT o.order_id, o.amount, c.tier
    FROM orders o
    INNER JOIN customers c ON o.customer_id = c.customer_id
```

> **输出主键推导**：DeltaRing 会根据编译后的拓扑算子（`causal_asof_join`、`stream_join`、`event_time_window`、`scd_type2`、`vector_project_filter`）自动推导安全的目标端主键，避免 1 对多 Join 或改写主键列导致误覆盖与误删。

---

## 2. 跨表隐私脱敏（`transform.privacy`）

使用通过 `${ENV:...}` 或 `key_file` 注入的密钥，在同库/跨表间生成确定性一致的脱敏令牌：

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `key` | `string` | 条件 | `null` | HMAC 密钥（务必用 `${ENV:VAR}`）。当 `rules` 非空或 `new_column_policy: mask_default` 时必填；与 `key_file` 互斥。 |
| `key_file` | `path` | 条件 | `null` | 密钥文件路径；与 `key` 互斥。 |
| `default_domain` | `string` | 否 | `default` | 跨表令牌域隔离前缀。 |
| `new_column_policy` | `string` | 否 | `allow` | 上游新增未声明列时的策略：`allow`、`mask_default` 或 `pause_table`。 |
| `declared_columns` | `map<string, list>` | 否 | `{}` | 每张表的已知列名白名单，配合新增列检测使用。 |
| `rules` | `map<string, list>` | 否 | `{}` | 按表名（或 `"*"`）配置的列脱敏规则列表（支持 `hmac_token`、`hmac_int64`、`email`、`phone`、`id_card`、`bank_card`、`keep_prefix_suffix`、`numeric_perturb`、`json_paths`、`constant`、`redact_null`）。 |

```yaml
transform:
  privacy:
    key: "${ENV:PRIVACY_HMAC_KEY}"
    default_domain: prod_v1
    new_column_policy: mask_default
    rules:
      public.users:
        - column: user_id
          kind: hmac_int64
        - column: email
          kind: { email: { hash_local: true } }
        - column: ssn
          kind: redact_null
```

---

## 3. Wasm 自定义算子（`transform.wasm`）

无状态 Arrow C ABI v2 Wasm 模块支持运行中 `SIGHUP` 热替换，上线前可用 `deltaring validate-wasm` 校验导出接口：

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `path` | `path` | 是 | — | `.wasm` 产物文件路径。 |
| `input_column` | `string` | 否 | `price` | 单列输入名（v1 兼容）。 |
| `output_column` | `string` | 否 | `wasm_out` | 单列输出名（v1 兼容）。 |
| `input_columns` | `list<string>` | 否 | `[]` | Arrow C ABI v2 多列输入名。 |
| `output_columns` | `list<object>` | 否 | `[]` | 多列输出定义（`{ name, type, precision?, scale? }`）。 |
| `max_memory_mb` | `u32` | 否 | `64` | 沙箱线性内存上限（MiB，`>= 1`）。 |
| `fuel_per_row` | `u64` | 否 | `null` | 可选的单行指令燃料上限。 |

---

## 4. 微批 HTTPS 外调富化（`transform.callout`）

通过有界并发的 HTTPS POST 微批调用外部风控、评分或字典服务，并支持 `replay_cache_path` 用于 `shadow-diff` 离线复现：

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `url` | `string` | 是* | — | HTTPS 接口地址（*仅当设置 `replay_cache_path` 时可省略）。 |
| `input_columns` | `list<string>` | 是 | — | 每次请求发送的源列名列表（非空）。 |
| `output_column` | `string` | 是 | — | 追加的输出列名（不得与 `input_columns` 重名）。 |
| `output_type` | `string` | 否 | `float64` | `float64` \| `int64` \| `utf8_view` \| `binary_view`。 |
| `batch_size` | `usize` | 否 | `64` | 单次微批条数（`1..=1024`）。 |
| `max_in_flight_batches` | `usize` | 否 | `4` | 并发在途请求上限（`>= 1`）。 |
| `batch_timeout_ms` | `u64` | 否 | `5000` | 单批请求超时毫秒（`>= 1`）。 |
| `max_session_calls` | `u64` | 否 | `1000` | 单次运行最大外部调用次数配额。 |
| `max_session_items` | `u64` | 否 | `100000` | 单次运行最大外调行数配额。 |
| `degrade_policy` | `string` | 否 | `mark_dlq` | 超时或失败时的降级方式：`mark_dlq`（隔离入死信）或 `null_fallback`（写 `NULL`）。 |
| `auth_header` | `string` | 否 | `null` | 可选 `Authorization` 请求头（请使用 `${ENV:...}`）。 |
| `response_field` | `string` | 否 | `values` | 响应 JSON 中的结果数组字段名。 |
| `cache_max_entries` | `usize` | 否 | `65536` | L0 内存缓存条目上限（`>= 1`）。 |
| `cache_max_bytes` | `usize` | 否 | `33554432` | L0 缓存字节上限（默认 `32 MiB`，`>= 64`）。 |
| `replay_cache_path` | `path` | 否 | `null` | 离线缓存文件，供 `shadow-diff` 确定性回放。 |
| `tls` | `object` | 否 | `null` | 统一 HTTP `tls:` 配置块。 |
