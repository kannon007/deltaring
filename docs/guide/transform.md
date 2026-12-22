# Transform: SQL, Privacy Masking, Wasm & Callout

The optional `transform:` block runs in-process between `source` and `sink` with zero serialization and deterministic replay.

---

## Top-Level `transform:` Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `table` | `string` | No | `null` | Scope the transform to one table in a multi-table job (e.g. `public.trades`). |
| `sql` | `string` | No | `null` | SQL projection, filter, `GROUP BY`, `TUMBLE`/`HOP` window, or `JOIN`. Mutually exclusive with `topology_pb`. |
| `topology_pb` | `path` | No | `null` | Precompiled protobuf topology artifact produced by `deltaring compile`. Mutually exclusive with `sql`. |
| `watermark` | `object` | No | `null` | Event-time watermark config (`event_time_column`, `max_out_of_orderness_ms`). Zero wall-clock reads. |
| `join_route` | `object` | No | `null` | 2-table streaming join routing (`tables: [left, right]`, `target_table`). Supported only with `read_mode: cdc_only`. |
| `privacy` | `object` | No | `null` | Zero-copy cross-table PII masking and new-column DDL guard. |
| `wasm` | `object` | No | `null` | Sandboxed Arrow C ABI v2 Wasm UDF transform (supports `< 5 ms` `SIGHUP` hot-swap). |
| `callout` | `object` | No | `null` | Micro-batch HTTPS enrichment with bounded concurrency, L0 cache, and DLQ degradation. |

At least one of `sql`, `topology_pb`, `privacy`, `wasm`, or `callout` must be set inside `transform:`.

---

## 1. SQL, Watermarks & 2-Table Stream Joins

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
    event_time_column: event_ts        # Int64 or Arrow Timestamp (s/ms/us/ns)
    max_out_of_orderness_ms: 5000      # >= 0 (default 0)
```

For 2-table streaming joins (`read_mode: cdc_only`), configure `join_route`:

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

> **Primary-key derivation**: DeltaRing automatically derives sink primary keys from the compiled topology (`causal_asof_join`, `stream_join`, `event_time_window`, `scd_type2`, and `vector_project_filter`) so non-unique projections or 1-to-N joins never emit unsafe single-column PKs.

---

## 2. Privacy Masking (`transform.privacy`)

Deterministic, zero-copy cross-table masking using HMAC keys injected via `${ENV:...}` or `key_file`:

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `key` | `string` | Cond. | `null` | HMAC secret via `${ENV:VAR}`. Required when `rules` is non-empty or `new_column_policy: mask_default`. Mutually exclusive with `key_file`. |
| `key_file` | `path` | Cond. | `null` | Path to a file containing the HMAC key. Mutually exclusive with `key`. |
| `default_domain` | `string` | No | `default` | Domain separation prefix for deterministic cross-table tokens. |
| `new_column_policy` | `string` | No | `allow` | Behavior when upstream adds an undeclared column: `allow`, `mask_default`, or `pause_table`. |
| `declared_columns` | `map<string, list>` | No | `{}` | Per-table allowlist of known column names for new-column DDL detection. |
| `rules` | `map<string, list>` | No | `{}` | Per-table (or `"*"`) list of `PrivacyColumnRule` objects (`hmac_token`, `hmac_int64`, `email`, `phone`, `id_card`, `bank_card`, `keep_prefix_suffix`, `numeric_perturb`, `json_paths`, `constant`, `redact_null`). |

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

## 3. Wasm UDF (`transform.wasm`)

Sandboxed stateless Arrow C ABI v2 Wasm modules can be hot-swapped live via `SIGHUP` (`deltaring validate-wasm` validates modules upfront):

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `path` | `path` | Yes | — | Path to compiled `.wasm` artifact. |
| `input_column` | `string` | No | `price` | Single input column (v1 compatibility). |
| `output_column` | `string` | No | `wasm_out` | Single output column (v1 compatibility). |
| `input_columns` | `list<string>` | No | `[]` | Multi-column inputs for Arrow C ABI v2. |
| `output_columns` | `list<object>` | No | `[]` | Multi-column outputs (`{ name, type, precision?, scale? }`). |
| `max_memory_mb` | `u32` | No | `64` | Linear memory ceiling in MiB (`>= 1`). |
| `fuel_per_row` | `u64` | No | `null` | Optional per-row deterministic instruction budget. |

---

## 4. Micro-Batch HTTPS Callout (`transform.callout`)

Enriches rows via bounded, cached HTTPS POST micro-batches with deterministic replay (`replay_cache_path` for `shadow-diff`):

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `url` | `string` | Yes* | — | HTTPS endpoint (*may be omitted only when `replay_cache_path` is set). |
| `input_columns` | `list<string>` | Yes | — | Non-empty list of source columns sent per item. |
| `output_column` | `string` | Yes | — | Appended output column name (must not collide with `input_columns`). |
| `output_type` | `string` | No | `float64` | `float64` \| `int64` \| `utf8_view` \| `binary_view`. |
| `batch_size` | `usize` | No | `64` | Items per HTTP request (`1..=1024`). |
| `max_in_flight_batches` | `usize` | No | `4` | Bounded concurrent HTTP requests (`>= 1`). |
| `batch_timeout_ms` | `u64` | No | `5000` | Per-batch timeout in ms (`>= 1`). |
| `max_session_calls` | `u64` | No | `1000` | Hard call quota per session. |
| `max_session_items` | `u64` | No | `100000` | Hard item quota per session. |
| `degrade_policy` | `string` | No | `mark_dlq` | On timeout/error: `mark_dlq` (isolates affected rows) or `null_fallback`. |
| `auth_header` | `string` | No | `null` | Optional `Authorization` header value (use `${ENV:...}`). |
| `response_field` | `string` | No | `values` | JSON array field name in response payload. |
| `cache_max_entries` | `usize` | No | `65536` | L0 in-memory cache entry bound (`>= 1`). |
| `cache_max_bytes` | `usize` | No | `33554432` | L0 cache byte bound (`32 MiB`, `>= 64`). |
| `replay_cache_path` | `path` | No | `null` | Offline L0 cache dump for deterministic `shadow-diff` replay. |
| `tls` | `object` | No | `null` | Unified HTTP `tls:` block. |
