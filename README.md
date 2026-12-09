# DeltaRing

**English** | [简体中文](README.zh-CN.md)

**DeltaRing** is a single-binary, zero-serialization streaming + batch incremental sync and stateful compute microkernel built on **Safe Rust**, **Apache Arrow (`60.2`)**, and **DBSP $\mathbb{Z}$-set algebra** (`deltaringd` daemon + `deltaring` CLI).

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-1.85%2B-orange.svg)](rust-toolchain.toml)

---

## Quick Start

### 1. Build & Verify

```bash
# Run full workspace tests
cargo test --workspace

# Run built-in end-to-end microkernel self-check
cargo run -p deltaringd -- --self-check

# Build lightweight edge daemon (< 25 MiB)
cargo build --profile release-edge -p deltaringd --no-default-features
```

### 2. MySQL 8.0 / PostgreSQL 16 -> Apache Iceberg v2 (Lakehouse)

```rust
use std::sync::Arc;
use deltaring_connector::{
    FsSyncCheckpointStore, MultiTableVoqDriver, ReadMode, SourceMetadata,
    SyncRunnerConfig, TableId, VoqConfig, WriteMode, run_table_snapshot_sync,
};
use deltaring_connectors::{
    IcebergTransactionalSink, LocalIcebergV2Committer, MysqlBinlogCursor,
    MysqlBinlogStream, MysqlCatalogSplitAdapter, MysqlClientConfig, MysqlWireClient,
};
use deltaring_state::FjallStateStore;

// 1) Connect to MySQL 8.0 (supports stock caching_sha2_password RSA-OAEP & GTID)
let my_cfg = MysqlClientConfig::new("127.0.0.1", 3306, "root", Some("shop".into()));
let mut my_conn = MysqlWireClient::connect(&my_cfg)?;
let mut my_src = MysqlCatalogSplitAdapter::new(&mut my_conn, 10_000, 1);
let tbl = TableId::new("shop", "orders");
let src_spec = my_src.table_spec(&tbl)?;

// 2) Fence Binlog GTID watermark BEFORE snapshot, then run crash-safe snapshot -> Iceberg v2
let mut my_cdc = MysqlBinlogStream::new(MysqlWireClient::connect(&my_cfg)?, 177, MysqlBinlogCursor::default());
my_cdc.register_table_schema(tbl.clone(), Arc::clone(&src_spec.schema));
let _fence = my_cdc.fence_cursor()?;

let committer = LocalIcebergV2Committer::open_or_create("./data/iceberg", "shop", "orders", src_spec.schema.clone())?;
let mut ice_sink = IcebergTransactionalSink::new(tbl.clone(), committer, vec!["id".into()]);
let mut ckpt_store = FsSyncCheckpointStore::new("./data/ckpt")?;

let cfg = SyncRunnerConfig {
    read_mode: ReadMode::SnapshotThenCdc,
    write_mode: WriteMode::Upsert,
    ..Default::default()
};
run_table_snapshot_sync(&mut my_src, &tbl, &mut ice_sink, &mut ckpt_store, None, &cfg)?;

// 3) Hand off to MultiTableVoqDriver for continuous Binlog Row v2 -> Iceberg MoR Equality Delete sync
let state = Arc::new(FjallStateStore::open("./data/fjall", 8 * 1024 * 1024)?);
let mut driver = MultiTableVoqDriver::new(1, my_src.capabilities(), VoqConfig::default(), state, ckpt_store)?;
driver.register_table_sink(src_spec, Box::new(ice_sink), WriteMode::Upsert)?;
let _report = driver.step_cdc_round(&mut my_cdc, 128)?;
```

### 3. PostgreSQL 16 -> StarRocks / Apache Doris (MPP 2PC)

```rust
use deltaring_connector::{ReadMode, SyncRunnerConfig, TableId, WriteMode, run_table_snapshot_sync};
use deltaring_connectors::{
    OlapDialect, OlapTableSink, PgCatalogSplitAdapter, PgClientConfig, PgQueryClient, StarRocks2PcCommitter,
};

let pg_cfg = PgClientConfig::new("127.0.0.1", 5432, "postgres", "shop");
let mut pg_conn = PgQueryClient::connect(&pg_cfg)?;
let mut pg_src = PgCatalogSplitAdapter::new(&mut pg_conn, 10_000, false);

// OlapTableSink reflects target schema via `DESCRIBE` and streams zero-HashMap `__op` batches via 2PC
let mut sr_sink = OlapTableSink::new(
    OlapDialect::StarRocks,
    "analytics",
    "orders",
    StarRocks2PcCommitter::new(1, sr_http_transport),
    sr_ddl_executor,
);
run_table_snapshot_sync(
    &mut pg_src,
    &TableId::new("public", "orders"),
    &mut sr_sink,
    &mut ckpt_store,
    None,
    &SyncRunnerConfig { read_mode: ReadMode::FullSnapshot, write_mode: WriteMode::Upsert, ..Default::default() },
)?;
```

> See [real_stage4_cross_db_pg16_mysql8_chaos.rs](crates/deltaring-connectors/tests/real_stage4_cross_db_pg16_mysql8_chaos.rs) and [stage4_chaos_recovery_and_nxm_reconcile.rs](crates/deltaring-connectors/tests/stage4_chaos_recovery_and_nxm_reconcile.rs) for full runnable end-to-end pipelines (including `PgTransactionalSink` `COPY BINARY`, `MysqlTransactionalSink` `XA 2PC`, and 64-VNode fingerprint verification).

---

## 1. Performance & Measured Benchmarks

All figures below are measured on local `--release` (`-O3`) benchmarks (reproducible via `cargo bench -p deltaring-ring --bench phase0_gates` and documented in [docs/PHASE0_FALSIFICATION.md](docs/PHASE0_FALSIFICATION.md)):

| Benchmark | Measured Result | Baseline / Target |
| :--- | :--- | :--- |
| **Cross-thread micro-batch ring latency** (`rtrb` SPSC, `batch=64`) | **`P50 = 5.30 µs`** · **`P99 = 18.20 µs`** · **`P99.9 = 82.70 µs`** | Well below `P99 < 2 ms` target |
| **1M-key stateful operator throughput** (`1,048,576` keys, SoA + ROF prefetch) | **`4.66 M rows/s`** (`225.2 ms`, single core) | **`9.21x`** vs text row `HashMap` (`0.51 M rows/s`)<br>**`1.63x`** vs 16B binary `HashMap` (`2.86 M rows/s`) |
| **Full-tuple $\mathbb{Z}$-set retraction cancellation** (`16,384`-row batch) | **`4.89 M rows/s`**, **`99.99%`** cancelled (`16,382 / 16,384`) | Zero-copy `StringView` underlying `Buffer` reuse |
| **32-group `VNode` paged CoW snapshot freeze** (`1,048,576` keys) | **`8.50 µs`** per group (`32,768` active keys), **`2.73%`** CoW page copy overhead | `< 3%` memory delta, strict `Read-Your-Writes` |
| **Stream vs Batch bit-exact determinism** (`batch=64` vs `batch=16,384`) | Identical Zstd Parquet byte hash **`0xa5a2294fd3d8d8a3`** | 100% byte-identical across dirty rows, retractions, heartbeats & DDL |
| **Edge single-binary footprint** (`release-edge`, `--no-default-features`) | **`11.92 MiB`** (`deltaringd`) | Zero `tokio` / zero `datafusion-*`, `< 25 MiB` budget |

- **Connector Stage-2 throughput benchmarks** (`1M`-row `ZeroComputeSplice` / `OrderedOpStream`, `500K`-row `VNodeCompaction`, `32,768`-bucket `VNodeFingerprintTracker`, `200`-table `VoqCoordinator` spill, `Iceberg v2` MoR):
  ```powershell
  cargo bench -p deltaring-connectors --bench connector_stage2_bench
  ```

---

## 2. Supported Source & Sink Matrix

### Sources

| Engine / Protocol | Crate Module | Snapshot / Incremental Batch | Live CDC |
| :--- | :--- | :--- | :--- |
| **PostgreSQL 16** | `deltaring-connectors::postgres` | `pg_catalog` discovery, index/`ctid` lazy cursor splits, 58 PG types | `pgoutput` v1 logical replication, 200+ table multiplexer, exported snapshot alignment, TOAST cache |
| **MySQL 8.0** | `deltaring-connectors::mysql` | `information_schema` discovery, arbitrary composite-PK cursor splits | Native `caching_sha2_password` RSA-OAEP, `Binlog Row v2 / GTID`, `MINIMAL` image, source `XA`, `0000-00-00` 1-bit DLQ |
| **Apache Iceberg v2** | `deltaring-connectors::lakehouse` | Manifest index cursor splits | Incremental snapshot-chain scan + Equality Delete MoR reads |
| **SQL Server / Oracle** | `deltaring-connectors::dialects` | `SqlServerDialect` / `OracleDialect` parameterized composite-PK pagination | Via `IpcSidecarBridge` |
| **MongoDB** | `deltaring-connectors::mongodb` | Bijective Extended-JSON `_id` cursor splits | Change Streams (`RawDocument` / `ControlledFlatten` + `_overflow_json`) |
| **Apache Kafka** | `deltaring-connectors::kafka` | — | Partition offset pull & monotonic commit |
| **StarRocks / Doris** | `deltaring-connectors::olap` | Metadata discovery & split reads | — (MPP analytical sources run in offline/batch mode) |

### Sinks

| Engine / Protocol | Crate Module | Write & Schema Evolution Capabilities | Commit Guarantee |
| :--- | :--- | :--- | :--- |
| **PostgreSQL 16** | `PgTransactionalSink` | Micro-batch SQL, `COPY (FORMAT BINARY)` `TEMP`/`UNLOGGED` staging merge, partial updates | `TwoPhase` (`PREPARE TRANSACTION`) |
| **MySQL 8.0** | `MysqlTransactionalSink` | `AS _qn ON DUPLICATE KEY UPDATE`, partial-column updates, safe online `ALTER TABLE` | `TwoPhase` (`XA START/PREPARE/COMMIT`) or single-txn ledger |
| **Apache Iceberg v2** | `IcebergTransactionalSink` | Parquet data files, Equality Deletes, `OverwriteTable` / partition overwrite, time travel | `AtomicCas` |
| **StarRocks / Doris** | `OlapTableSink` | Live `DESCRIBE` reflection, zero-HashMap `__op` ordered stream, `NOT NULL` delete placeholders | `TwoPhase` (2PC Stream Load) |
| **SQL Server / Oracle** | `AdbcDialectSink` | Dialect `MERGE INTO` / `DELETE` / `ora$ptt_stage_tmp` staging | Transactional commit + idempotent ledger |
| **MongoDB** | `MongoSidecarConnector` | `bulkWrite` (`ReplaceOne` / `UpdateSet` + `$unset` / `DeleteOne`) | `IdempotentReplay` + `InFlightEpochFence` |
| **Apache Kafka** | `deltaring-connectors::kafka` | Micro-batch produce | `AtLeastOnce` |

---

## 3. Extending with New Sources & Sinks

DeltaRing separates connector plugins from the core runner through neutral **`N + M` contracts** defined in [source_api.rs](crates/deltaring-connector/src/source_api.rs) and [sink_api.rs](crates/deltaring-connector/src/sink_api.rs). Adding a new source or sink requires **zero changes to existing connectors or core orchestration**.

### Option 1: Native Safe Rust Plugin (Recommended)

Add a submodule under `crates/deltaring-connectors/src/` and implement the stateless traits aligned with `TableSpec`, `LogicalType`, and `DeltaBatch`:

1. **Implementing a New Source** (3 mandatory stateless traits; add `MultiplexedCdcStream` if supporting live CDC):
   ```rust
   use deltaring_connector::{
       SourceMetadata, SplitEnumerator, SplitReader, MultiplexedCdcStream,
       NamespaceFilter, SourceCapabilities, TableId, TableSpec,
       SplitCursor, SplitDesc, CursorFence, CdcEvent, OpaqueCursor, ConnectorError,
   };
   use deltaring_core::DeltaBatch;

   pub struct MySource { /* configuration and connection handle only; no local checkpoint state */ }

   impl SourceMetadata for MySource {
       fn capabilities(&self) -> SourceCapabilities { /* declare supports_cdc, emits_full_before_image, etc. */ todo!() }
       fn list_tables(&mut self, filter: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> { todo!() }
       fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> { todo!() }
   }

   impl SplitEnumerator for MySource {
       fn next_split(
           &mut self,
           spec: &TableSpec,
           cursor: Option<&SplitCursor>,
           target_rows: usize,
       ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> { todo!() }
   }

   impl SplitReader for MySource {
       fn read_split(
           &mut self,
           spec: &TableSpec,
           split: &SplitDesc,
       ) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> { todo!() }
   }

   // Optional: implement MultiplexedCdcStream only if the source provides live change logs:
   impl MultiplexedCdcStream for MySource {
       fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> { todo!() }
       fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> { todo!() }
       fn ack_cursor(&mut self, min_committed: &OpaqueCursor) -> Result<(), ConnectorError> { Ok(()) }
   }
   ```

2. **Implementing a New Sink** (`SinkSchemaAdmin` + `TransactionalTableSink`, plus optional `LakehouseTableSink` facade):
   ```rust
   use deltaring_connector::{
       SinkSchemaAdmin, TransactionalTableSink, PreparedToken, SinkCapabilities,
       SinkReceipt, SinkWriteOp, TableId, TableSchemaPlan, TableSpec, WriteMode, ConnectorError,
   };

   pub struct MySink { /* ... */ }

   impl SinkSchemaAdmin for MySink {
       fn capabilities(&self) -> SinkCapabilities { /* truthfully declare TwoPhase / AtomicCas / IdempotentReplay / AtLeastOnce */ todo!() }
       fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> { todo!() }
       fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> { todo!() }
   }

   impl TransactionalTableSink for MySink {
       fn table_id(&self) -> &TableId { todo!() }
       fn capabilities(&self) -> SinkCapabilities { todo!() }
       fn begin_epoch(&mut self, txn_label: &str, epoch_id: u64, mode: WriteMode) -> Result<(), ConnectorError> { todo!() }
       fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> { todo!() }
       fn prepare_epoch(&mut self, txn_label: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> { todo!() }
       // commit_epoch MUST be idempotent: replay of an already-committed txn_label returns Ok
       fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> { todo!() }
       fn abort_by_label(&mut self, txn_label: &str, token: Option<&PreparedToken>) -> Result<(), ConnectorError> { todo!() }
   }
   ```

3. Plug directly into `run_table_snapshot_sync` (crash-safe snapshot & resume) and `MultiTableVoqDriver` (multi-table CDC, per-table `VoqCoordinator` async DDL isolation, 5-term Iron Ledger, and `VNodeFingerprintTracker` bucket reconciliation).

### Option 2: New RDBMS Dialect (ADBC SQL Template)

For SQL/ADBC databases, implement `EnterpriseRdbmsDialect` following [mssql.rs](crates/deltaring-connectors/src/dialects/mssql.rs) or [oracle.rs](crates/deltaring-connectors/src/dialects/oracle.rs) to reuse `AdbcDialectSource` and `AdbcDialectSink` (cursor splits, parameterized queries, `MERGE INTO`, and schema evolution).

### Option 3: Out-of-Process Isolated Sidecar (IPC Pipe)

For engines requiring heavy C/C++ drivers or separate runtimes, implement the zero-copy Arrow IPC `SidecarControlReq` / `SidecarControlResp` loop (see [worker.rs](crates/deltaring-connectors/src/mongodb/worker.rs)), managed automatically by `IpcSidecarBridge`.

---

## 4. Script & SQL Usage Examples

### Example 1: Compile SQL / JSON Specs & Eject Standalone Rust (`deltaring` CLI)

1. **Compile ANSI SQL into a `PipelineTopology` (`.pb`) and inspect column lineage**:
   ```bash
   cargo run -p deltaring-cli -- compile \
     --sql "SELECT symbol, price / volume AS unit_px FROM ticks WHERE volume > 0.0" \
     --table "ticks:symbol:utf8,price:f64,volume:f64" \
     --pipeline-id 7 \
     --name tick_sql_cli \
     -o plan.pb

   cargo run -p deltaring-cli -- inspect plan.pb --json
   ```

2. **Compile a JSON pipeline spec and eject lock-free Safe Rust `OperatorCartridge` code**:
   ```json
   // pipeline_spec.json
   {
     "pipeline_id": 42,
     "name": "spec_filter_vwap",
     "schema_version": 2,
     "nodes": [
       { "node_id": 1, "operator_kind": "min_volume_filter", "config": { "min_volume": 5.0 } },
       { "node_id": 2, "operator_kind": "causal_vwap", "config": {} }
     ],
     "edges": [
       { "from_node_id": 1, "to_node_id": 2, "partition": "forward" }
     ]
   }
   ```
   ```bash
   cargo run -p deltaring-cli -- compile --spec pipeline_spec.json -o spec_plan.pb
   cargo run -p deltaring-cli -- eject --plan spec_plan.pb -o cartridge.rs
   cargo run -p deltaring-cli -- validate-wasm my_operator.wat --max-memory-mb 16 --json
   ```

### Example 2: `deltaringd` PG Wire Control Plane + `psql` SQL Scripts

1. **Start `deltaringd` with the PostgreSQL v3 control plane**:
   ```bash
   cargo run -p deltaringd --features control-plane -- --serve-pg 127.0.0.1:5432
   ```
   > Run the offline microkernel self-check with: `cargo run -p deltaringd -- --self-check`

2. **Manage pipelines and inspect Iron Ledgers via standard `psql` or SQL scripts**:
   ```sql
   CREATE PIPELINE live_vwap_pipe AS SELECT symbol, price FROM ticks;

   SHOW PIPELINES;
   SELECT * FROM deltaring_sys.pipelines;
   SELECT * FROM deltaring_sys.iron_ledgers;
   SELECT * FROM deltaring_sys.backpressure;

   HOTSWAP PIPELINE live_vwap_pipe;
   DROP PIPELINE IF EXISTS live_vwap_pipe;
   ```
   Or execute non-interactively in a single `psql` batch command:
   ```bash
   psql "host=127.0.0.1 port=5432 user=deltaring dbname=deltaring sslmode=disable" \
     -v ON_ERROR_STOP=1 \
     -c "CREATE PIPELINE p1 AS SELECT symbol, price FROM ticks" \
     -c "SELECT * FROM deltaring_sys.pipelines" \
     -c "SELECT * FROM deltaring_sys.iron_ledgers"
   ```

### Example 3: Built-In Verification & Real-Database Scripts (PowerShell)

```powershell
# Full workspace unit & integration tests
cargo test --workspace
cargo test -p deltaring-connectors --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings

# Run local subprocess, SIGKILL recovery, fuzz, and optional Docker suites (PG16 / SeaweedFS / Kafka)
.\scripts\run_all_local_real_tests.ps1 -SkipDocker -SkipExternalReaders

# Run live Docker MySQL 8.0 <-> PostgreSQL 16 bidirectional 2PC chaos & 64-VNode reconciliation
cargo test -p deltaring-connectors --test real_mysql8_binlog_gtid_and_xa_sink -- --ignored --nocapture
cargo test -p deltaring-connectors --test real_stage4_cross_db_pg16_mysql8_chaos -- --ignored --nocapture
```

---

## 5. Documentation & License

- [Architecture Specification](docs/architecture/deltaring_v3_0.md) · [Workspace & Dependency DAG](docs/architecture/DIRECTORY_DESIGN.md) · [Connector Architecture](docs/architecture/CONNECTOR_ARCHITECTURE.md)
- [Requirements & Roadmap](docs/REQUIREMENTS_AND_ROADMAP.md) · [Phase-0 Benchmark Ledger](docs/PHASE0_FALSIFICATION.md) · [Contributor & Kernel Invariants Guide](AGENTS.md)
- **License**: [Apache License, Version 2.0](LICENSE)
