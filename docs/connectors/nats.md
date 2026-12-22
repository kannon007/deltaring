# NATS JetStream (`kind: nats`)

Pure-Rust synchronous TCP + `rustls` NATS JetStream connector supporting durable Pull consumers and `Nats-Msg-Id` deduplicated publishing.

---

## Capabilities

| Feature | Source | Sink |
| :--- | :--- | :--- |
| Supported `read_mode` | `full_snapshot`, `incremental_batch`, `snapshot_then_cdc`, `cdc_only` | — |
| Supported `write_mode` | — | `append` (plus ordered CDC stream with `format.type: cdc_json`); rejects `upsert`, `overwrite_table`, `overwrite_partition` |
| Commit Guarantee | JetStream explicit ACK after sink commit | `IdempotentReplay` (deterministic `Nats-Msg-Id` per epoch+row) |
| Supported Formats | `raw`, `cdc_json`, `jsonl`, `csv`, `arrow_ipc`, `protobuf` *(not `schema_registry`)* | Same |

---

## Source Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `servers` | `list<string>` | Yes | — | NATS server URLs / `host:port` list. |
| `stream` | `string` | Yes | — | JetStream stream name. |
| `subject` | `string` | Yes | — | Subject filter to pull from. |
| `durable_consumer` | `string` | Yes | — | Durable JetStream pull consumer name. |
| `auth_mode` | `string` | No | `none` | `none` \| `user_pass` \| `token`. |
| `user` / `password` / `token` | `string` | Auth | `null` | Auth credentials (`${ENV:...}`). |
| `format` | `object` | No | `{ type: raw }` | Payload codec (see [Stream Formats](/guide/formats)). |
| `namespace` / `table` | `string` | No | `nats` / `subject` | Logical table identity exposed downstream. |
| `pk_columns` | `list<string>` | No | `[]` | Optional logical PK columns. |
| `batch_size` | `usize` | No | `1024` | Max messages pulled per JetStream fetch (`> 0`). |
| `ack_wait_ms` | `u64` | No | `30000` | JetStream ACK wait timeout in ms (`> 0`). |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | No | `5000` / `10000` | TCP timeouts and unified TCP `tls:` block. |

---

## Sink Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `servers` | `list<string>` | Yes | — | NATS server list. |
| `stream` | `string` | No | `null` | Optional target JetStream stream name checked by `doctor`. |
| `subject` | `string` | Yes | — | Destination NATS subject. |
| `auth_mode` / `user` / `password` / `token` | — | No | `none` | Same auth options as Source. |
| `format` | `object` | No | `{ type: raw }` | Output codec (`cdc_json` enables ordered changelog publishing). |
| `key_columns` | `list<string>` | No | `[]` | Optional columns hashed into message key headers. |
| `drop_column_policy` / `require_exact_once` | — | No | `keep_nullable` / `false` | Standard sink guards. |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | No | `5000` / `10000` | TCP timeouts and unified TCP `tls:` block. |

### Source YAML Example

```yaml
source:
  kind: nats
  servers: ["nats-1.internal:4222"]
  stream: TELEMETRY
  subject: "telemetry.events"
  durable_consumer: deltaring_iceberg_pull
  auth_mode: token
  token: "${ENV:NATS_TOKEN}"
  batch_size: 1024
  ack_wait_ms: 30000
  format:
    type: jsonl
    columns:
      - { name: event_id, data_type: string, nullable: false }
      - { name: event_ts, data_type: timestamptz, nullable: false }
      - { name: value, data_type: f64, nullable: true }
  tls:
    mode: verify_full
```

See full template: [`examples/jobs/nats_to_iceberg_rest.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/nats_to_iceberg_rest.yaml).
