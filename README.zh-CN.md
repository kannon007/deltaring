# DeltaRing

[English](README.md) | **简体中文**

**DeltaRing** 是一个基于 **Safe Rust + Apache Arrow (`60.2`) + DBSP $\mathbb{Z}$-set 代数** 构建的单二进制流批一体增量同步与有状态计算微内核（守护进程 `deltaringd` + 工具链 `deltaring`）。

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-1.85%2B-orange.svg)](rust-toolchain.toml)

---

## 快速启动（Quick Start）

### 1. 编译与微内核自检

```bash
# 运行全工作区单测与集成测试
cargo test --workspace

# 运行微内核端到端离线自检
cargo run -p deltaringd -- --self-check

# 构建边缘裁剪单二进制（< 25 MiB）
cargo build --profile release-edge -p deltaringd --no-default-features
```

### 2. MySQL 8.0 / PostgreSQL 16 同步到 Apache Iceberg v2（数据湖）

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

// 1) 连接 MySQL 8.0（原生支持 caching_sha2_password RSA-OAEP 与 GTID）
let my_cfg = MysqlClientConfig::new("127.0.0.1", 3306, "root", Some("shop".into()));
let mut my_conn = MysqlWireClient::connect(&my_cfg)?;
let mut my_src = MysqlCatalogSplitAdapter::new(&mut my_conn, 10_000, 1);
let tbl = TableId::new("shop", "orders");
let src_spec = my_src.table_spec(&tbl)?;

// 2) 全量前先锁定 Binlog GTID 高水位，再执行断点可续传的全量入湖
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

// 3) 切换至 MultiTableVoqDriver 持续消费 Binlog Row v2 -> Iceberg Equality Delete
let state = Arc::new(FjallStateStore::open("./data/fjall", 8 * 1024 * 1024)?);
let mut driver = MultiTableVoqDriver::new(1, my_src.capabilities(), VoqConfig::default(), state, ckpt_store)?;
driver.register_table_sink(src_spec, Box::new(ice_sink), WriteMode::Upsert)?;
let _report = driver.step_cdc_round(&mut my_cdc, 128)?;
```

### 3. PostgreSQL 16 同步到 StarRocks / Apache Doris（MPP 2PC）

```rust
use deltaring_connector::{ReadMode, SyncRunnerConfig, TableId, WriteMode, run_table_snapshot_sync};
use deltaring_connectors::{
    OlapDialect, OlapTableSink, PgCatalogSplitAdapter, PgClientConfig, PgQueryClient, StarRocks2PcCommitter,
};

let pg_cfg = PgClientConfig::new("127.0.0.1", 5432, "postgres", "shop");
let mut pg_conn = PgQueryClient::connect(&pg_cfg)?;
let mut pg_src = PgCatalogSplitAdapter::new(&mut pg_conn, 10_000, false);

// OlapTableSink 通过 DESCRIBE 反射实表结构，并以零 HashMap 的 __op 流式直写走 2PC 提交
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

> 完整可运行端到端样例（含 `PgTransactionalSink` `COPY BINARY`、`MysqlTransactionalSink` `XA 2PC` 及 64 桶 `VNode` 内容指纹对账）可直接参考 [real_stage4_cross_db_pg16_mysql8_chaos.rs](crates/deltaring-connectors/tests/real_stage4_cross_db_pg16_mysql8_chaos.rs) 与 [stage4_chaos_recovery_and_nxm_reconcile.rs](crates/deltaring-connectors/tests/stage4_chaos_recovery_and_nxm_reconcile.rs)。

---

## 1. 实测性能与核心指标

以下数据均来自本机 Release（`-O3`）基准测试（可运行 `cargo bench -p deltaring-ring --bench phase0_gates` 与 [docs/PHASE0_FALSIFICATION.md](docs/PHASE0_FALSIFICATION.md) 复现）：

| 压测项 | 实测指标 | 对比基准 / 红线 |
| :--- | :--- | :--- |
| **跨线程微批环网延迟**（`rtrb` SPSC，`batch=64`） | **`P50 = 5.30 µs`** · **`P99 = 18.20 µs`** · **`P99.9 = 82.70 µs`** | 远低于 `P99 < 2 ms` 延迟红线 |
| **百万 Key 有状态算子单核吞吐**（`1,048,576` Key，SoA + ROF 预取） | **`4.66 M rows/s`**（`225.2 ms`） | vs 文本行 `HashMap` **`9.21x`**（`0.51 M rows/s`）<br>vs 16B 二进制 `HashMap` **`1.63x`**（`2.86 M rows/s`） |
| **全列 $\mathbb{Z}$-set 撤回风暴抵消**（`16,384` 行批） | **`4.89 M rows/s`**，抵消率 **`99.99%`**（`16,382 / 16,384`） | `StringView` 过滤底层 `Buffer` 零拷贝复用 |
| **32 组 `VNode` 页式 CoW 快照冻结**（`1,048,576` 注册 Key） | 单组 `32,768` 活跃 Key 冻结 **`8.50 µs`**，并发写页开销 **`2.73%`** | `< 3%` 内存波动，强一致 `Read-Your-Writes` |
| **流批逐比特确定性**（`batch=64` vs `batch=16,384`） | 导出 Zstd Parquet 字节哈希同为 **`0xa5a2294fd3d8d8a3`** | 含脏行、乱序撤回、心跳与加列 **`100%` 逐字节一致** |
| **边缘单二进制体积**（`release-edge`, `--no-default-features`） | **`11.92 MiB`**（`deltaringd`） | 零 `tokio` / 零 `datafusion-*`，`< 25 MiB` 上限 |

- **连接器 Stage-2 吞吐压测**（`ZeroComputeSplice` / `OrderedOpStream` 100 万行、`VNodeCompaction` 50 万行、`VNodeFingerprintTracker` 32,768 桶、200 表 `VoqCoordinator` 溢写、`Iceberg v2` MoR）：
  ```powershell
  cargo bench -p deltaring-connectors --bench connector_stage2_bench
  ```

---

## 2. 支持的 Source 与 Sink 矩阵

### 数据源（Source）

| 引擎 / 协议 | 实现模块 | 离线全量 / 增量能力 | 实时 CDC 能力 |
| :--- | :--- | :--- | :--- |
| **PostgreSQL 16** | `deltaring-connectors::postgres` | `pg_catalog` 发现、索引/`ctid` 游标懒分片、58 种 PG 类型 | `pgoutput` v1 逻辑复制、200+ 表多路复用、导出快照对齐、Toast 缓存 |
| **MySQL 8.0** | `deltaring-connectors::mysql` | `information_schema` 发现、任意复合主键游标分片 | 原生 `caching_sha2_password` RSA-OAEP、`Binlog Row v2 / GTID`、`MINIMAL` 镜像、源端 `XA`、`0000-00-00` 行级 DLQ 旁路 |
| **Apache Iceberg v2** | `deltaring-connectors::lakehouse` | 清单文件下标游标分片 | 按快照链增量扫清单 + Equality Delete MoR 读取 |
| **SQL Server / Oracle** | `deltaring-connectors::dialects` | `SqlServerDialect` / `OracleDialect` 参数化复合主键游标分页 | 通过 `IpcSidecarBridge` 接入 |
| **MongoDB** | `deltaring-connectors::mongodb` | `_id` 扩展 JSON 双射编码游标分片 | Change Streams（`RawDocument` / `ControlledFlatten` + `_overflow_json`） |
| **Apache Kafka** | `deltaring-connectors::kafka` | — | 分区位点拉取与单调确认 |
| **StarRocks / Doris** | `deltaring-connectors::olap` | 元数据发现与分片读取 | —（MPP 分析源默认仅做离线/批式读取） |

### 目标端（Sink）

| 引擎 / 协议 | 实现模块 | 写入与演进能力 | 事务一致性等级 |
| :--- | :--- | :--- | :--- |
| **PostgreSQL 16** | `PgTransactionalSink` | 微批 SQL、大批 `COPY (FORMAT BINARY)` `TEMP`/`UNLOGGED` 暂存合并、局部列更新 | 真两阶段提交（`PREPARE TRANSACTION`） |
| **MySQL 8.0** | `MysqlTransactionalSink` | `AS _qn ON DUPLICATE KEY UPDATE`、局部列更新、在线安全 `ALTER TABLE` | 真两阶段提交（`XA START/PREPARE/COMMIT`）或单事务账本 |
| **Apache Iceberg v2** | `IcebergTransactionalSink` | Parquet 数据文件、Equality Delete、`OverwriteTable` / 分区覆盖、时间旅行 | 乐观锁原子提交（`AtomicCas`） |
| **StarRocks / Doris** | `OlapTableSink` | `DESCRIBE` 实表结构反射、零 HashMap `__op` 直写、`NOT NULL` 删除零值占位 | 真两阶段提交（2PC Stream Load） |
| **SQL Server / Oracle** | `AdbcDialectSink` | 方言 `MERGE INTO` / `DELETE` / `ora$ptt_stage_tmp` 暂存 | 事务提交 + 幂等账本 |
| **MongoDB** | `MongoSidecarConnector` | `bulkWrite`（`ReplaceOne` / `UpdateSet` + `$unset` / `DeleteOne`） | `IdempotentReplay` + `InFlightEpochFence` |
| **Apache Kafka** | `deltaring-connectors::kafka` | 微批写出 | `AtLeastOnce` |

---

## 3. 如何扩展新的 Source 与 Sink

DeltaRing 采用 **`N + M` 中立微内核契约**（定义在 [source_api.rs](crates/deltaring-connector/src/source_api.rs) 与 [sink_api.rs](crates/deltaring-connector/src/sink_api.rs)），新接入任意数据源或目标库**无需修改任何已有连接器或编排器代码**。

### 方式一：原生 Safe Rust 扩展（推荐）

在 `crates/deltaring-connectors/src/` 下新增子模块并实现以下薄接口（所有类型对齐 `TableSpec`、`LogicalType` 与 `DeltaBatch`）：

1. **扩展新 Source**（必须实现 3 个无状态 Trait，CDC 源额外实现第 4 个）：
   ```rust
   use deltaring_connector::{
       SourceMetadata, SplitEnumerator, SplitReader, MultiplexedCdcStream,
       NamespaceFilter, SourceCapabilities, TableId, TableSpec,
       SplitCursor, SplitDesc, CursorFence, CdcEvent, OpaqueCursor, ConnectorError,
   };
   use deltaring_core::DeltaBatch;

   pub struct MySource { /* 仅保留配置与连接句柄，不在插件内保存检查点状态 */ }

   impl SourceMetadata for MySource {
       fn capabilities(&self) -> SourceCapabilities { /* 声明 supports_cdc / emits_full_before_image 等 */ todo!() }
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

   // 若支持实时增量 CDC，可选实现 MultiplexedCdcStream（纯离线/MPP 源无需实现）：
   impl MultiplexedCdcStream for MySource {
       fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> { todo!() }
       fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> { todo!() }
       fn ack_cursor(&mut self, min_committed: &OpaqueCursor) -> Result<(), ConnectorError> { Ok(()) }
   }
   ```

2. **扩展新 Sink**（实现 `SinkSchemaAdmin` + `TransactionalTableSink`；若只需单调用落盘接口，可额外实现 `LakehouseTableSink`）：
   ```rust
   use deltaring_connector::{
       SinkSchemaAdmin, TransactionalTableSink, PreparedToken, SinkCapabilities,
       SinkReceipt, SinkWriteOp, TableId, TableSchemaPlan, TableSpec, WriteMode, ConnectorError,
   };

   pub struct MySink { /* ... */ }

   impl SinkSchemaAdmin for MySink {
       fn capabilities(&self) -> SinkCapabilities { /* 如实声明 TwoPhase / AtomicCas / IdempotentReplay / AtLeastOnce */ todo!() }
       fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> { todo!() }
       fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> { todo!() }
   }

   impl TransactionalTableSink for MySink {
       fn table_id(&self) -> &TableId { todo!() }
       fn capabilities(&self) -> SinkCapabilities { todo!() }
       fn begin_epoch(&mut self, txn_label: &str, epoch_id: u64, mode: WriteMode) -> Result<(), ConnectorError> { todo!() }
       fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> { todo!() }
       fn prepare_epoch(&mut self, txn_label: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> { todo!() }
       // commit_epoch 必须保证幂等：重放已提交 txn_label 时直接返回 Ok
       fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> { todo!() }
       fn abort_by_label(&mut self, txn_label: &str, token: Option<&PreparedToken>) -> Result<(), ConnectorError> { todo!() }
   }
   ```

3. 接入后直接复用通用编排器 `run_table_snapshot_sync`（全量/断点续传）与 `MultiTableVoqDriver`（多表增量、`VoqCoordinator` 异步 DDL 隔离、五项铁账及 `VNodeFingerprintTracker` 逐桶核对）。

### 方式二：快速扩展 RDBMS 方言（ADBC SQL 模板）

若目标库支持 SQL 与 ADBC，只需参考 [mssql.rs](crates/deltaring-connectors/src/dialects/mssql.rs) 或 [oracle.rs](crates/deltaring-connectors/src/dialects/oracle.rs) 实现 `EnterpriseRdbmsDialect`，即可零样板代码直接获得 `AdbcDialectSource` 与 `AdbcDialectSink` 的全量分片、参数化查询、`MERGE INTO` 及表结构演进能力。

### 方式三：进程外隔离 Sidecar（IPC 管道）

对于依赖重型 C/C++ 驱动或独立运行时的数据库，参考 [worker.rs](crates/deltaring-connectors/src/mongodb/worker.rs) 实现基于零拷贝 Arrow IPC 的 `SidecarControlReq` / `SidecarControlResp` 子进程协议，由宿主侧 `IpcSidecarBridge` 自动托管生命周期与崩溃重启。

---

## 4. 脚本与 SQL 使用示例

### 示例 1：SQL 与 JSON 脚本编译、校验及 Rust 算子弹出（`deltaring` CLI）

1. **直接用 ANSI SQL 编译计算拓扑（`.pb`）并查看列级血缘**：
   ```bash
   cargo run -p deltaring-cli -- compile \
     --sql "SELECT symbol, price / volume AS unit_px FROM ticks WHERE volume > 0.0" \
     --table "ticks:symbol:utf8,price:f64,volume:f64" \
     --pipeline-id 7 \
     --name tick_sql_cli \
     -o plan.pb

   cargo run -p deltaring-cli -- inspect plan.pb --json
   ```

2. **用 JSON 描述文件编译流算子 DAG 并弹出独立无锁 Safe Rust 代码（`eject`）**：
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

### 示例 2：`deltaringd` PG Wire 控制面 + `psql` SQL 脚本

1. **启动 `deltaringd` 控制面（PostgreSQL v3 线协议）**：
   ```bash
   cargo run -p deltaringd --features control-plane -- --serve-pg 127.0.0.1:5432
   ```
   > 离线轻量自检可执行：`cargo run -p deltaringd -- --self-check`

2. **使用标准 `psql` 客户端或 SQL 脚本管理管道与查看铁账**：
   ```sql
   -- 创建实时流计算管道
   CREATE PIPELINE live_vwap_pipe AS SELECT symbol, price FROM ticks;

   -- 查看活跃管道与系统状态表
   SHOW PIPELINES;
   SELECT * FROM deltaring_sys.pipelines;
   SELECT * FROM deltaring_sys.iron_ledgers;
   SELECT * FROM deltaring_sys.backpressure;

   -- 在线热更新与下线
   HOTSWAP PIPELINE live_vwap_pipe;
   DROP PIPELINE IF EXISTS live_vwap_pipe;
   ```
   也可单行脚本批处理执行：
   ```bash
   psql "host=127.0.0.1 port=5432 user=deltaring dbname=deltaring sslmode=disable" \
     -v ON_ERROR_STOP=1 \
     -c "CREATE PIPELINE p1 AS SELECT symbol, price FROM ticks" \
     -c "SELECT * FROM deltaring_sys.pipelines" \
     -c "SELECT * FROM deltaring_sys.iron_ledgers"
   ```

### 示例 3：仓库内置校验与真库实测脚本（PowerShell）

```powershell
# 全工作区单测与集成测试
cargo test --workspace
cargo test -p deltaring-connectors --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings

# 一键运行本地离线子进程、SIGKILL 恢复、Fuzz 及可选 Docker 真库实测（PG16 / SeaweedFS / Kafka）
.\scripts\run_all_local_real_tests.ps1 -SkipDocker -SkipExternalReaders

# 单独运行 Docker MySQL 8.0 <-> PostgreSQL 16 双向 2PC 混沌与 64-VNode 对账
cargo test -p deltaring-connectors --test real_mysql8_binlog_gtid_and_xa_sink -- --ignored --nocapture
cargo test -p deltaring-connectors --test real_stage4_cross_db_pg16_mysql8_chaos -- --ignored --nocapture
```

---

## 5. 文档导航与开源协议

- [架构设计说明书](docs/architecture/deltaring_v3_0.md) · [目录与依赖 DAG](docs/architecture/DIRECTORY_DESIGN.md) · [连接器架构规范](docs/architecture/CONNECTOR_ARCHITECTURE.md)
- [需求规格与路线图](docs/REQUIREMENTS_AND_ROADMAP.md) · [Phase-0 实测基准台账](docs/PHASE0_FALSIFICATION.md) · [贡献者与内核不变量指南](AGENTS.md)
- **开源协议**：[Apache License, Version 2.0](LICENSE)
