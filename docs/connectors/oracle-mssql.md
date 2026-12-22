# Oracle, SQL Server & Custom Sidecar (`oracle` / `mssql` / `sidecar`)

Proprietary C/OCI/ODBC database drivers are strictly isolated out-of-process behind DeltaRing's Arrow IPC Sidecar protocol (`DIPC` v1), keeping the main `deltaring` / `deltaringd` binary `#![forbid(unsafe_code)]` and memory-bounded.

---

## Capabilities

| Connector | `kind` | Source Features | Sink Guarantee |
| :--- | :--- | :--- | :--- |
| **Oracle Database** | `oracle` | Consistent `AS OF SCN` snapshots, keyless `ROWID` split pagination (persisted across restarts), ADBC/CDC sidecar | `IdempotentReplay` (keyed) / `AtLeastOnce` (keyless), partial updates when keyed |
| **SQL Server** | `mssql` | `SNAPSHOT` isolation snapshots, `rowversion` incremental watermarks (pinned `(low, high)` across restarts), ADBC/CDC sidecar | `IdempotentReplay` (keyed) / `AtLeastOnce` (keyless), partial updates when keyed |
| **Custom Sidecar** | `sidecar` | Arbitrary language/driver implementing `DIPC` v1 (`docs/SIDECAR_PROTOCOL.md`) | Configurable (`supports_upsert` / `supports_delete_by_key`) |

---

## Oracle Options (`kind: oracle`)

### Source & Sink Shared Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `uri` | `string` | Yes | — | Oracle connection URI (embedded credentials are auto-redacted). |
| `driver_path` | `string` | No | `null` | Path to ADBC shared library (`.so` / `.dll`). |
| `entrypoint` | `string` | No | `null` | Optional ADBC driver init symbol name. |
| `user` / `password` | `string` | No | `null` | Separate credentials (use `${ENV:ORACLE_PASSWORD}`). |
| `session_timezone` | `string` | No | `UTC` | Validated session timezone applied on connect. |
| `stmt_cache_cap` | `usize` | No | `64` | Prepared statement cache capacity (`> 0`). |
| `lob_chunk_bytes` / `max_lob_bytes` | `usize` | No | `65536` / `16 MiB` | Streaming CLOB/BLOB chunk size (`>= 1024`) and ceiling (`>= lob_chunk_bytes`). |
| `sidecar_bin` / `sidecar_args` | `string` / `list` | No | `null` / `[]` | Sidecar executable and arguments. |
| `sidecar_limits` | `object` | No | defaults | `rpc_timeout_ms` (`30000`), `max_frame_bytes`, `max_memory_mb` (`512`), `max_respawns`, `env_allowlist`. |
| `options` | `map<string, string>` | No | `{}` | Extra driver-specific key/value options. |

**Oracle Source-only**: `service_name` (`string`), `snapshot_scn` (`u64`, pin explicit flashback SCN).  
**Oracle Sink-only**: `target_namespace`, `table_name`, `drop_column_policy`, `require_exact_once`.

---

## SQL Server Options (`kind: mssql`)

Shares the exact same `uri`, `driver_path`, `entrypoint`, `user`, `password`, `session_timezone`, `stmt_cache_cap`, `lob_chunk_bytes`, `max_lob_bytes`, `sidecar_bin`, `sidecar_args`, `sidecar_limits`, and `options` fields as Oracle, plus:

| Option | Scope | Type | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `database` | Source & Sink | `string` | `null` | Target/source SQL Server database name. |
| `snapshot_isolation` | Source | `bool` | `true` | Require `ALLOW_SNAPSHOT_ISOLATION` (verified by `deltaring doctor`). |
| `rowversion_column` | Source | `string` | `null` | Track incremental changes using a `rowversion` / `timestamp` column. |
| `target_namespace` / `table_name` | Sink | `string` | source | Target schema and table overrides. |
| `drop_column_policy` / `require_exact_once` | Sink | — | `keep_nullable` / `false` | Standard sink guards. |

### Oracle / SQL Server YAML Example

```yaml
source:
  kind: mssql
  uri: "${ENV:MSSQL_URI}"
  database: core_erp
  snapshot_isolation: true
  rowversion_column: rv_ver
  session_timezone: UTC
  sidecar_bin: /usr/local/bin/deltaring-adbc-sidecar
  sidecar_limits:
    rpc_timeout_ms: 30000
    max_memory_mb: 512
```

---

## Custom IPC Sidecar (`kind: sidecar`)

Plug in any external connector implementing the [`DIPC` v1 binary protocol](https://github.com/kannon007/deltaring/blob/main/docs/SIDECAR_PROTOCOL.md):

| Option | Scope | Type | Required | Default | Description |
| :--- | :--- | :--- | :---: | :--- | :--- |
| `program` | Source & Sink | `string` | Yes | — | Sidecar executable path or name. |
| `args` | Source & Sink | `list<string>` | No | `[]` | CLI arguments passed to the child process. |
| `env` | Source & Sink | `map<string, string>` | No | `{}` | Extra environment variables (all values redacted as secrets). |
| `limits` | Source & Sink | `object` | No | defaults | `SidecarLimitsConfig` OS isolation bounds. |
| `supports_cdc` | Source | `bool` | No | `true` | Advertises whether the sidecar supports streaming CDC modes. |
| `emits_full_before_image` | Source | `bool` | No | `false` | Indicates full before-images on `UPDATE`/`DELETE`. |
| `target_namespace` / `table_name` | Sink | `string` | No | source | Target namespace/table overrides. |
| `supports_upsert` / `supports_delete_by_key` | Sink | `bool` | No | `true` | Capability flags (when `supports_upsert: false`, delivery tier downgrades to `AtLeastOnce`). |
| `drop_column_policy` / `require_exact_once` | Sink | — | No | `keep_nullable` / `false` | Standard sink guards. |
