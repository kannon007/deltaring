# 流编解码格式与声明式类型映射

消息类连接器（`kafka`、`nats`）通过统一的 `format:` 配置块（`StreamFormatConfig`）编解码消息体；无固定表结构的源端（`files`、`elasticsearch`、`redis`、`kafka`、`nats`）共用同一套 `ColumnSpec` 列类型语法。

---

## 流编解码格式（`format:`）

通过 `format.type` 选择编解码器：

| `format.type` | 支持 CDC 增删改（`+1/-1`） | 适用连接器 | 关键配置项 |
| :--- | :---: | :--- | :--- |
| `raw` *（默认）* | 否 | `kafka`、`nats` | 按原始二进制列 `payload` 读写。 |
| `cdc_json` | **是** | `kafka`、`nats` | `op_field`（`op`）、`before_field`（`before`）、`after_field`（`after`）、`ts_field`（`ts_ms`）、`columns`（**必填**）；`u` 事件任一半解析失败时成对隔离入 `dlq_mask`。 |
| `jsonl` | 否 | `kafka`、`nats` | `columns`（**必填**），每条消息一个 JSON 对象。 |
| `csv` | 否 | `kafka`、`nats` | `delimiter`（ASCII 字节或单字符，默认 `,`）、`quote`（ASCII 字节，默认 `"`）、`has_header`（`false`）、`columns`（**必填**）。 |
| `arrow_ipc` | **是** | `kafka`、`nats` | `columns`（可选，缺省时从 IPC 头推断）；遇到负权重自动编码 `__op` 列。 |
| `protobuf` | 否 | `kafka`、`nats` | `message_name`（**必填**）、`descriptor_path` 或 `descriptor_b64`（二选一**必填**）、`columns`（可选）。 |
| `schema_registry` | 仅 JSON CDC | 仅 `kafka` | 需配合 `schema_registry:` 配置块；`schema_type`: `auto` *（默认）* \| `avro` \| `protobuf` \| `json_schema`；`columns`（可选）。 |

> **目标端非 CDC 格式校验**：`kafka` 与 `nats` 目标端仅在使用支持 CDC 的编解码器时才允许 `upsert` 与删除操作；若搭配 `raw`、`jsonl`、`csv` 或 `protobuf` 发起删除/覆盖更新，会在预检或写入阶段显式报错，绝不把删除静默写成正权重插入。

### `cdc_json` 配置示例

```yaml
format:
  type: cdc_json
  op_field: op
  before_field: before
  after_field: after
  ts_field: ts_ms
  columns:
    - { name: order_id, data_type: i64, nullable: false }
    - { name: symbol, data_type: string, nullable: false }
    - { name: amount, data_type: "decimal(18,4)", nullable: true }
    - { name: created_at, data_type: timestamptz, nullable: false }
```

---

## `ColumnSpec` 声明式类型对照表

`columns:` / `schema:` 列表中每项格式为 `{ name, data_type, nullable }`（`nullable` 默认 `true`）。支持的 `data_type` 别名（大小写不敏感）：

| `data_type` 别名 | Apache Arrow 类型 |
| :--- | :--- |
| `bool`、`boolean` | `Boolean` |
| `i8`、`int8`、`tinyint` | `Int8` |
| `i16`、`int16`、`smallint` | `Int16` |
| `i32`、`int32`、`int`、`integer` | `Int32` |
| `i64`、`int64`、`bigint` | `Int64` |
| `u8`/`uint8`、`u16`/`uint16`、`u32`/`uint32`、`u64`/`uint64` | `UInt8` / `UInt16` / `UInt32` / `UInt64` |
| `f32`、`float32`、`float` | `Float32` |
| `f64`、`float64`、`double` | `Float64` |
| `decimal(p, s)`（`1 <= p <= 38`） | `Decimal128(p, s)` |
| `date`、`date32` / `date64` | `Date32` / `Date64` |
| `time`、`time64`、`time64_us` | `Time64(Microsecond)` |
| `timestamp_s` / `timestamp_ms` / `timestamp`、`timestamp_us` / `timestamp_ns` | `Timestamp(Second / Millisecond / Microsecond / Nanosecond, None)` |
| `timestamptz_ms` / `timestamptz`、`timestamptz_us` | `Timestamp(Millisecond / Microsecond, Some("UTC"))` |
| `utf8`、`utf8_view`、`string`、`text`、`varchar` | `Utf8View` |
| `binary`、`binary_view`、`bytes`、`blob` | `BinaryView` |
