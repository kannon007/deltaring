# S0 分阶段耗时实测台账与连接器 `Send` 审计

> **复现命令**：`cargo bench -p deltaring-connectors --bench stage_timing_profile`
> **构建配置**：`--release`（`opt-level = 3`, `lto = "thin"`, `codegen-units = 1`）
> **数据来源**：L2 `deltaring-connector::runner::stage_timing` 7 段微秒计时（`deltaring-ring` 内部保持 0 墙钟调用）

---

## 一、三场景实测基线（S1 优化前）

| 场景 | 行数 / 轮次 | 总耗时 (ms) | 吞吐 (k rows/s) | `source_decode` | `voq_dequeue` | `ring_compute` | `lowering` | `fingerprint` | `sink_prepare` | `commit_ack` |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **A：64 表混流 CDC → Iceberg v2 + 指纹** | 196,608 / 192 ep | 8,968.16 | 21.92 | 0.0% (1.0 ms) | 0.0% (0.2 ms) | 0.0% | 2.6% (234.7 ms) | 10.7% (957.8 ms) | 0.0% (1.5 ms) | **86.6% (7,740.9 ms)** |
| **B：单大表 8×16k Upsert/Delete → Iceberg v2 + 指纹** | 131,072 / 8 ep | 915.35 | 143.19 | 0.0% (0.1 ms) | 0.0% | 0.0% | **20.8% (189.8 ms)** | **12.5% (114.2 ms)** | 0.0% (0.06 ms) | **66.6% (607.5 ms)** |
| **C：单表 + 有状态 VWAP Ring + Iceberg v2 + 指纹** | 131,072 / 8 ep | 1,279.39 | 102.45 | 0.0% (0.09 ms) | 0.0% | **10.4% (132.3 ms)** | **14.7% (187.1 ms)** | **11.2% (142.9 ms)** | 0.0% (0.06 ms) | **63.7% (813.3 ms)** |

### 关键结论（数据证伪与 S1 优化靶点）

1. **确认单表 Ring 分片（2-B）当前不应提前做**：即使带 100 万级键结构的有状态 VWAP Ring（含每轮 Parquet 状态暂存），`ring_compute` 占比也只有 **10.4%**（远低于 50% 触发门槛）。
2. **定位出真正的头号瓶颈**：
   - `SyncIcebergTransactionalSink`（本地盘与 S3 现已统一至 `SyncObjectBackend` 实现）在 S0 阶段于 `prepare_epoch` 中仅缓存操作列表，`commit_epoch` 才执行 `fold_ordered_keyed_ops`、Parquet 编码、Avro 清单编码与文件落盘上传，导致 64%~87% 耗时堆在串行提交阶段（`sink_prepare = 0.0%`）。
   - 把不可变 Parquet 数据/删除/清单文件的编码与上传前移到 `prepare_epoch`（`commit_epoch` 仅执行轻量元数据原子 CAS，`abort_by_label` 清理未提交文件），即可将多表 `ring_compute + lowering + fingerprint + sink_prepare` 全部纳入 S1 按表并行池；同时单大表可在 `prepare_epoch` 内按分区/分块并行编码。

---

## 二、连接器与算子 `Send` 审计表（T5.1）

| 组件 | 位置 | `Send` 状态 | 说明 |
| :--- | :--- | :---: | :--- |
| `RingTransformStage` (`BatchTransformStage`) | `deltaring-connector/src/runner/ring_stage.rs` | 已满足 | 持有 `DeterministicRingRuntime` (`OperatorCartridge: Send`)、`CheckpointCoordinator`、`PreRingBatchEnricher: Send` |
| `TableFingerprintSession` | `deltaring-connector/src/runner/fingerprint_io.rs` | 已满足 | 持有 `VNodeFingerprintTracker` 与 `Option<Arc<dyn StateStore>>` |
| `PgTransactionalSink<PgQueryClient>` | `deltaring-connectors/src/postgres/sink.rs` | 已满足 | 纯 Safe Rust TCP/TLS 客户端，全字段 `Send` |
| `MysqlTransactionalSink<MysqlWireClient>` | `deltaring-connectors/src/mysql/sink.rs` | 已满足 | 纯 Safe Rust TCP/TLS 客户端，全字段 `Send` |
| `SyncIcebergTransactionalSink` / `IcebergRestSink` / `ObjectStoreFilesSink` | `deltaring-connectors/src/lakehouse/` | 已满足 | 基于 `Arc<dyn SyncObjectBackend>` (`Send + Sync`) 与 `ureq::Agent`（统一覆盖本地 `LocalFsBackend` 与 S3） |
| `OlapTableSink` / `ClickHouseSink` / `KafkaTransactionalSink` | `deltaring-connectors/src/{olap,clickhouse,kafka}/` | 已满足 | 共享 `ureq::Agent` 或纯 Rust TCP 客户端，无 `Rc`/`RefCell` |
| `IpcSidecarBridge` / `MongoSidecarConnector` / `AdbcDialectSink` | `deltaring-connector/src/bridges/`, `deltaring-connectors/src/{mongodb,dialects}/` | 已满足 | `SidecarTransport: Send`、`SidecarSpawner: Send`、`RdbmsDialect: Send + Sync` |
| `ShadowDiffSink` | `deltaring-connector/src/runner/shadow_sink.rs` | 已满足 | 仅持有标准集合与 Arrow 缓冲 |

全仓（含全部生产连接器与集成测试）零 `Rc<T>` / `RefCell<T>`，`ManagedTableSink` 与 `BatchTransformStage` 可安全统一加上 `+ Send` 约束。

---

## 三、S1 运行性能最终实测（3 次取中位数，纯 CPU + 真实本地盘）

> **复现命令**：`cargo bench -p deltaring-connectors --bench stage_timing_profile`（`--release`，每项连续运行 3 次取中位数）
> **测试机硬件**：12th Gen Intel Core i5-12450H（4P + 4E 核）

| 场景 | 行数 / 轮次 | 对照基线 (ms) | 优化后中位数 (ms) | 吞吐 (k rows/s) | 加速比 | 验收对照 |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| **A2-CPU：200 表 CDC → Iceberg v2（纯 CPU）** | 409,600 / 400 ep | 1T: 765.80 | **8T: 153.16** | **2,674.28** | **5.00×** | `T5.2` `≥ 4×` **达标** |
| **A1-Disk：64 表 CDC → Iceberg v2 + 指纹（本地盘）** | 196,608 / 192 ep | S0: 8,968.16<br>S1-1T: 4,879.49 | **8T: 1,461.83** | **134.49** | **6.13× (vs S0)**<br>**3.34× (vs 1T)** | 真实本地 SSD 全量 `fsync` 下提速 6.13× |
| **D-CPU：单宽表 8 分区 4×131k（10 列，纯 CPU）** | 524,288 / 4 ep | 1T 编码: 349.7<br>1T 总计: 395.6 | **8T 编码: 84.7**<br>**8T 总计: 128.3** | **4,087.35** | 编码 **4.13×**<br>总链路 **3.08×** | `T5.3` `≥ 3×` **达标** |
| **D-Disk：单宽表 8 分区 4×131k（10 列，本地盘）** | 524,288 / 4 ep | 1T 编码: 538.4<br>1T 总计: 666.2 | **8T 编码: 171.9**<br>**8T 总计: 297.7** | **1,761.30** | 编码 **3.13×**<br>总链路 **2.24×** | 真实本地 SSD 含 `fsync` 编码仍达 **3.13× 达标** |
| **B-Disk：单大表 8×16k Upsert/Del + 指纹** | 131,072 / 8 ep | S0: 915.35 | **547.95** | **239.21** | **1.67×** | 单表不回退且提速 67% |
| **C-Disk：单表 + 有状态 VWAP Ring + 指纹** | 131,072 / 8 ep | S0: 1,279.39 | **761.49** | **172.13** | **1.68×** | `ring_compute` 仅 **11.9%**（远低于 50%），维持延后 2-B |

### 关键优化归因

1. **消除 `epoch_writer.rs` 无效 Arrow IPC 序列化**：`payload_hash` 仅在 `IdempotentReplay + Upsert` 重试校验时需要；跳过 `TwoPhase` / `AtomicCas` / `Append` 路径的整批 IPC 序列化后，宽表 `lowering` 耗时从 `318 ms` 骤降至 `39~52 ms`。
2. **双模式分组提交（`voq_group_commit.rs`）**：同时覆盖 `TwoPhase` 与 `AtomicCas`/`IdempotentReplay`，将 200 表每轮 400 次串行 `sync_manifest.json` 刷盘压缩为常数 2 次并并行执行 `sink.commit_epoch`，200 表 8 线程纯 CPU 达 **5.00×**、64 表真盘相对 S0 达 **6.13×**。
3. **单表 8 分区无拷贝索引分组 + 8 核并行 `take_record_batch`/编码**：`sink_prepare` 在纯 CPU 下达 **4.13×**、在真实本地 SSD 含 `fsync` 下达 **3.13×**，全面突破 `T5.3` `≥ 3×` 验收线。
