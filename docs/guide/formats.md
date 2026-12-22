# Stream Formats & Declarative Type Mapping

Message-oriented connectors (`kafka` and `nats`) decode and encode payloads using a shared `format:` block (`StreamFormatConfig`). Schemaless sources (`files`, `elasticsearch`, `redis`, `kafka`, `nats`) share the same `ColumnSpec` type syntax.

---

## Stream Formats (`format:`)

Select a codec with `format.type`:

| `format.type` | CDC Ops (`+1/-1` Delete/Upsert) | Supported Connectors | Key Options |
| :--- | :---: | :--- | :--- |
| `raw` *(default)* | No | `kafka`, `nats` | Emits/reads raw binary payload column (`payload`). |
| `cdc_json` | **Yes** | `kafka`, `nats` | `op_field` (`op`), `before_field` (`before`), `after_field` (`after`), `ts_field` (`ts_ms`), `columns` (**required**). Isolates half-corrupt `u` (`before`+`after`) pairs atomically in `dlq_mask`. |
| `jsonl` | No | `kafka`, `nats` | `columns` (**required**). One JSON object per message. |
| `csv` | No | `kafka`, `nats` | `delimiter` (ASCII byte or 1-char string, default `,`), `quote` (ASCII byte, default `"`), `has_header` (`false`), `columns` (**required**). |
| `arrow_ipc` | **Yes** | `kafka`, `nats` | `columns` (optional; inferred from IPC schema if omitted). Encodes `__op` automatically for negative Z-set weights. |
| `protobuf` | No | `kafka`, `nats` | `message_name` (**required**), `descriptor_path` or `descriptor_b64` (one **required**), `columns` (optional). |
| `schema_registry` | JSON CDC only | `kafka` only | Requires `schema_registry:` block. `schema_type`: `auto` *(default)* \| `avro` \| `protobuf` \| `json_schema`; `columns` (optional). |

> **Non-CDC codecs on sinks**: On `kafka` and `nats` sinks, capabilities (`supports_upsert`, `supports_delete_by_key`, `accepts_ordered_op_stream`) are gated on CDC-capable codecs. Sending deletes or upserts with a non-CDC codec (`raw`, `jsonl`, `csv`, `protobuf`) fails preflight instead of silently writing deletes as positive inserts.

### Example: `cdc_json`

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

## Declarative `ColumnSpec` Type Table

Every `columns:` / `schema:` list entry has `{ name, data_type, nullable }` (`nullable` defaults to `true`). Accepted `data_type` strings (case-insensitive):

| `data_type` Aliases | Apache Arrow Type |
| :--- | :--- |
| `bool`, `boolean` | `Boolean` |
| `i8`, `int8`, `tinyint` | `Int8` |
| `i16`, `int16`, `smallint` | `Int16` |
| `i32`, `int32`, `int`, `integer` | `Int32` |
| `i64`, `int64`, `bigint` | `Int64` |
| `u8`, `uint8` / `u16`, `uint16` / `u32`, `uint32` / `u64`, `uint64` | `UInt8` / `UInt16` / `UInt32` / `UInt64` |
| `f32`, `float32`, `float` | `Float32` |
| `f64`, `float64`, `double` | `Float64` |
| `decimal(p, s)` (`1 <= p <= 38`) | `Decimal128(p, s)` |
| `date`, `date32` / `date64` | `Date32` / `Date64` |
| `time`, `time64`, `time64_us` | `Time64(Microsecond)` |
| `timestamp_s` / `timestamp_ms` / `timestamp`, `timestamp_us` / `timestamp_ns` | `Timestamp(Second / Millisecond / Microsecond / Nanosecond, None)` |
| `timestamptz_ms` / `timestamptz`, `timestamptz_us` | `Timestamp(Millisecond / Microsecond, Some("UTC"))` |
| `utf8`, `utf8_view`, `string`, `text`, `varchar` | `Utf8View` |
| `binary`, `binary_view`, `bytes`, `blob` | `BinaryView` |
