# DeltaRing Out-of-Process Arrow IPC Sidecar Wire Protocol (`DIPC` v1)

> **Scope**: Concise wire specification for running untrusted C ADBC/OCI/ODBC drivers (`AdbcIsolationMode::SubprocessSidecar`), Oracle LogMiner / SQL Server CDC/CT workers (`serve_rdbms_cdc_sidecar_loop`), and the standalone pure Safe-Rust MongoDB worker (`deltaring-mongo-sidecar`) out-of-process over `stdin`/`stdout` pipes while keeping `deltaringd` 100% `#![forbid(unsafe_code)]`.

---

## 1. Binary Framing (`DIPC` — 86B Header + Payload + 8B Checksum)

Every message on `stdin` (host → worker) and `stdout` (worker → host) is framed identically (all integers little-endian):

| Offset | Size | Field | Notes |
| :---: | :---: | :--- | :--- |
| `0` | `4 B` | `magic` | ASCII `"DIPC"` (`[0x44, 0x49, 0x50, 0x43]`) |
| `4` | `1 B` | `kind` | `0 = Batch`, `1 = Ack`, `2 = Control` |
| `5` | `64 B` | `envelope` | `FrameEnvelope` (`#[repr(C, align(64))]` LE) |
| `69` | `1 B` | `flags_u8` | Low 4 bits must match `envelope.flags & 0x0F`; bit `4` (`0x10`) = `HAS_DLQ_ENTRIES` |
| `70` | `4 B` | `z_len` | `z_weights` section length (`rows * 4` bytes, `i32` LE; `0` for `Control`/`Ack`) |
| `74` | `4 B` | `m_len` | `dlq_mask` packed bitset length (`ceil(rows / 8)` bytes; `0` for `Control`/`Ack`) |
| `78` | `4 B` | `e_len` | `dlq_entries` length (`5 B` per entry: `row_offset: u32 LE` + `code: u8`, strictly increasing) |
| `82` | `4 B` | `ipc_len` | Payload length: JSON UTF-8 for `Control`, cursor bytes for `Ack`, Zstd-compressed **Arrow IPC Stream (`60.2`, Metadata V5)** for `Batch` |
| `86` | `z+m+e+ipc` | `body` | Concatenated `[z_weights \| dlq_mask \| dlq_entries \| ipc_or_json]` |
| `end-8` | `8 B` | `hash64` | `deterministic_hash64(frame[0..end-8])` (`u64` LE); mismatch aborts frame immediately |

- **Frame Budget**: Default `max_frame_bytes = 64 MiB` (`DEFAULT_MAX_SIDECAR_FRAME_BYTES`); decompressed Arrow IPC memory is hard-capped at `8 × max_frame_bytes` to block zip-bomb OOMs.
- **Stdout Exclusivity**: Workers MUST reserve `stdout` strictly for `DIPC` frames; diagnostics go ONLY to `stderr` (never logging secrets).

---

## 2. Control RPC Contract (`SidecarControlReq` / `SidecarControlResp`)

Each RPC exchanges one `Control` request frame (JSON-serialized `SidecarControlReq`) — followed by 1 trailing `Batch` frame on `WriteOp` — and receives one `Control` response frame (`SidecarControlResp`) — followed by `N` trailing `Batch` frames on `SplitBatches { batch_count }` or `1` trailing `Batch` frame on `Cdc(Data { .. })`. Any handler error returns `SidecarControlResp::Error { message }` with 0 trailing batches.

| Category | `SidecarControlReq` (14 RPCs) | `SidecarControlResp` | Trailing `Batch` |
| :--- | :--- | :--- | :---: |
| **Catalog** | `ListTables { catalog, namespaces }`, `TableSpec { table }` | `Tables(Vec<TableId>)`, `Spec(Option<SidecarTableSpecWire>)` | `0` |
| **Snapshots** | `NextSplit { table, cursor, target_rows }`, `ReadSplit { table, split_id, payload }` | `Split(Option<(id, payload, next_cur)>)`, `SplitBatches { batch_count }` | `0` / `batch_count` |
| **CDC** | `FenceCursor`, `NextCdcEvent { after_cursor }`, `AckCursor { cursor }` | `Fence { cursor, exported_snapshot_id }`, `Cdc(SidecarCdcWire)`, `Unit` | `0` / `1` on `Data` |
| **Sink DDL** | `InspectTable { table }`, `ApplyPlan { table, plan }` | `Spec(Option<...>)`, `Unit` | `0` |
| **Sink 2PC** | `BeginEpoch`, `WriteOp`, `PrepareEpoch`, `CommitEpoch`, `AbortByLabel` | `Unit`, `RowsWritten(u64)`, `Prepared(token)`, `Committed { .. }`, `Unit` | Req `1` on `WriteOp` |

---

## 3. Process Isolation, Respawn & Cursor Conventions

- **Process Sandboxing (`ChildProcessSidecarTransport`)**: Spawns child via `Command::env_clear()`, re-injecting ONLY `SidecarLimits::env_allowlist` (`PATH`, `LANG`, `LC_ALL`, `TZ`, `TMPDIR`/`TMP`/`TEMP`, `SYSTEMROOT`/`COMSPEC`) plus explicit `extra_envs` (credentials travel ONLY via isolated env, **never CLI argv**). Enforces `50 ms`-sliced RPC deadlines (`rpc_timeout`, default `30 s`), bounded `stderr` ring buffer (`64 KiB`), Linux `/proc/<pid>/status` `VmRSS` cap (`512 MiB`), and `Drop` `kill() + wait()` zombie reaping.
- **Crash-Respawn & Synthetic `Abort`**: On child crash (`Io`, `UnexpectedEof`, `Timeout`), `IpcSidecarBridge` reaps the dead child, increments `respawn_count` (bounded by `max_respawns`, default `5`), and:
  - Retries idempotent read/catalog/split/commit RPCs from the persisted `SplitCursor` / `PreparedToken`;
  - If a CDC transaction (`open_cdc_xid`) was mid-flight at crash, emits a **synthetic `CdcEvent::Abort { xid }`** so downstream VOQ buffers discard uncommitted rows, then seeks the respawned worker via `NextCdcEvent { after_cursor: committed_cdc_cursor }`;
  - Never auto-retries mid-`WriteOp` / `PrepareEpoch` (fails cleanly so the runner replays the epoch idempotently).
- **Opaque CDC Cursor Conventions (`OpaqueCursor`)**:
  - **MongoDB Change Streams**: raw BSON document bytes of MongoDB's `{ "_data": "..." }` resume token (and `cursor.postBatchResumeToken` for idle 0-event `FenceCursor`).
  - **Oracle LogMiner**: UTF-8 `"ora_lm:<scn>:<rs_id>:<ssn>"` (`V$LOGMNR_CONTENTS` op codes `1/2/3/6/7/36`).
  - **SQL Server CDC**: UTF-8 `"mssql_cdc:<lsn_hex>:<seqval_hex>"` (`cdc.fn_cdc_get_all_changes_*`, `__$operation 1..4`).
  - **SQL Server Change Tracking**: UTF-8 `"mssql_ct:<sys_change_version>"` (`CHANGETABLE(CHANGES ...)`).
