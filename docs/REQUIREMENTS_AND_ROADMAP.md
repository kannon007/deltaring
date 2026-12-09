# DeltaRing — 结构化需求规格与“核心优先”总体研发计划（Master Plan）

> **架构母本**：[docs/architecture/deltaring_v3_0.md](architecture/deltaring_v3_0.md) · **目录与依赖 DAG**：[docs/architecture/DIRECTORY_DESIGN.md](architecture/DIRECTORY_DESIGN.md)
> **Phase-0 实测台账**：[docs/PHASE0_FALSIFICATION.md](PHASE0_FALSIFICATION.md)（`Gate 0.1 ~ 0.4` 已全部实测通过）
> **排期总原则（Core-First, Plumbing-Last）**：按技术壁垒密度与不可替代性严格排序（`P0 -> P4`），先把微内核的计算表达、有状态算子、无锁水位状态机与持久恢复做到极致且 100% 离线确定性可测，最后再挂外围协议与长尾连接器。

---

## 一、 已锁定架构与协作决策（User-Locked Decisions）

1. **`A1` · 分阶段 `/run-workflow` 与三段式红队门控**：
   - 按大阶段（`P1 -> P2 -> P3 -> P4`）分批运行动态工作流；
   - 每个微任务（`T_i.j`）强制串联 **「红队批判与方案审查（只读） → 模块编码与双模确定性单测 → 独立架构与铁账审计（失败最多 2 轮根因修复）」**；
   - 一旦批判环节识别出未决的架构/语义分叉（`NEEDS_USER_DECISION`），工作流立即熔断并返回向用户询问；每完成一个大阶段向用户汇报验收后再启动下一阶段。
2. **`A2` · 单一列存底座对齐与服务端体积分离**：
   - 全 Workspace 统一升级并锁死 **`arrow-* / parquet = 60.2`**，与 **`datafusion-* = 56.0.0`** 及后续 **`slatedb = 0.18`** 共享唯一 `arrow ^60.2` 和 `object_store ^0.14.2`（`cargo tree -d` 零分裂）。
   - 遵循架构 §4.3：将重型 `datafusion-sql` / `datafusion-optimizer` 收敛至 `deltaring-plan` 的 `sql-compiler` Feature（供 `deltaring-cli` 控制面编译使用），服务端 `deltaringd` 边缘裁剪构建保持轻量运行态，确保二进制体积远低于 `< 25 MB` 红线。
3. **`A3` · `P2` 首条真实库 CDC 源锁定（禁空壳 Crate）**：
   - **`T2.1`（DBLog 无锁高低水位全增量状态机）+ `T2.4`（PostgreSQL 逻辑复制 WAL + `pgoutput` v1 纯 Safe Rust 解码 $\to$ Parquet(ALP) 入湖闭环）**为 `P2` 唯一优先对接的真实库 CDC 源。
   - **永久禁止**引入 crates.io 上的占位空壳依赖 `pg_replicate = "0.1"`（经实测仅含 `add(2, 2)` 桩代码）；PostgreSQL 逻辑复制协议帧（`'w'` / `'k'` / `'r'`）与 `pgoutput` v1 二进制解码全部在 `crates/deltaring-connectors/src/postgres/` 中以纯 Safe Rust 实现。
4. **`A4` · `P4` 依赖减法与纯 Safe Rust 协议决策**：
   - **永久禁止**以下会破坏单一列存底座或引入 C/C++/汇编构建链的外部依赖：
     - `iceberg 0.11`（拉入 `arrow 58.4` 造成列存分裂，并引入 `opendal` 与锁定的 `object_store 0.14.2` 冲突）；
     - `rdkafka`（强绑定 C++ `librdkafka-sys` FFI，破坏跨平台纯 Rust 构建与体积红线）；
     - `pgwire`（拉入 `aws-lc-rs` C/汇编密码学工具链）。
   - 锁定纯 Safe Rust 与单一底座增量依赖：`arrow-ipc = 60.2`（`zstd`）、`arrow-flight = 60.2`（`flight-sql`）、`tonic = 0.14.9`（禁启用任何 `tls-*` 特性）、`prost-types = 0.14`、`futures = 0.3`、`adbc_core = 0.25` 及 `object_store = 0.14.2`（`fs`）；所有异步/网络/云存储依赖严格隔离在可选特性（`deltaring-gateway/{async-callout, pg-server, flight} 与 deltaring-connectors/lakehouse-cloud`、`bins/deltaringd/control-plane`）后，默认/边缘 `deltaringd` 保持零 `tokio`、零 `datafusion-*` 且体积 `< 25 MB`。

---

## 二、 核心量化红线（SLA / SLO）

- **极低资源底座**：边缘裁剪态单静态二进制 `< 25 MB`（P0 实测含完整 Arrow/Parquet/Zstd 仅 `5.02 MB`），空载物理 RSS `< 40 MB`；`4C8G` 单机混流承载 `> 200` 张表。
- **极致吞吐与低延迟**：实时流态环网端到端 `P99 < 2 ms`（P0 实测 `21.10 µs`）；百万活跃 Key 有状态计算单核吞吐 `>= 8x` 行序列化方案（P0 实测 `8.82x`，达 `5.29 M rows/s`）。
- **流批 100% 逐比特确定性**：同一算子拓扑在 `batch=64` 与 `batch=16,384` 下输出字节哈希与内部状态位模式 `100%` 一致。
- **四本铁账守恒**：每个 `EpochBarrier` 强制核验 `Source + Synthesized == SinkCommitted + Filtered + AuxDLQ`（无状态管道 `Synthesized == 0`，有状态算子如实记录 DBSP 撤回放大与窗口发射行）、算子级局部守恒及核心数值列带权（`z_weight * scaled_value`，跳过 `NULL`）定点校验和。
- **生产零停机免疫**：在线 `ALTER TABLE` 加列、单行脏数据 `1-bit DLQ` 旁路、冷表 `200ms` 水位心跳、单算子 `.wasm` 热更均实现 `0` 秒全局停机。

---

## 三、 细化微任务工作分解清单（14-Task WBS：`P1 -> P4`）

### 阶段 `P1`：编译拓扑大脑、8 大核心有状态算子与一键 `Eject`（5 个微任务）

| 任务 ID | 归属模块 | 核心交付与架构映射 | 前置红队批判焦点 | 硬验收门控 |
| :---: | :--- | :--- | :--- | :--- |
| **`T1.1`** | `Cargo.toml`<br/>`deltaring-plan::proto`<br/>`deltaring-plan::assembler` | 升级 Workspace 至 `Arrow/Parquet 60.2` + `prost 0.14`；实现与 [deltaring_plan.proto](../proto/deltaring_plan.proto) 1:1 对齐的 Protobuf 拓扑编解码及 `< 0.2 ms` 物理算子图装配器 | 校验 `arrow 60.2` 升级零破坏 P0 测试；确保 `cargo tree -d` 核心列存零分裂；核对 Protobuf 字段完整覆盖 8 大标准算子配置 | `cargo tree -d` 零重复；拓扑编解码与装配 `< 0.2 ms`；P0 全部测试全绿 |
| **`T1.2`** | `deltaring-plan::expr`<br/>`deltaring-plan::sql_compiler` | 接入 `datafusion-physical-expr 56.0`（运行态）与 feature-gated `sql-compiler`（`datafusion-sql` + `datafusion-optimizer`）；构建 `DlqSafeExpr` 表达式求值核 | 拦截除零/溢出/非法转型导致整批 `Err` 中断的问题，统一转为 `1-bit dlq_mask`；严禁引入 DataFusion 拉取式 `ExecutionPlan` 调度器 | SQL `SELECT/WHERE` 经列裁剪与谓词下推编译为 `PipelineTopology`；注入脏行零中断且四本铁账闭合 |
| **`T1.3`** | `deltaring-plan::stdlib_sync` | 实现增量同步 4 基石：`VectorProjectFilter`、`PkDeduplicateUpsert`、`StringViewJsonExtract`、`ScdType2Tracker` 并注册至装配器 | 去重/SCD2 更新必须发出精确配对 `-1/+1` 撤回；JSON 提取禁反序列化整棵 DOM，基于 `StringView` 原位切片并将畸形 JSON 旁路至 `Aux DLQ` | 4 算子全部通过 `batch=64` vs `batch=16,384` 逐比特对齐与铁账守恒测试 |
| **`T1.4`** | `deltaring-plan::stdlib_quant` | 实现流批量化 4 王牌：`CausalAsOfJoin`、`EventTimeWindowAgg`、`OnlineMomentsFaer`（Welford + `faer 0.24` 岭回归）、`MultiTableRegexRouter` | **防未来函数审查**：`AS OF JOIN` 严守 `t_right <= t_left`；窗口 100% 依赖 `watermark_ts` 禁读墙钟；`faer` 奇异矩阵岭正则防 `NaN` | 构造未来时间戳诱饵测试验证零泄露；4 算子流态 `64` 与批态 `16,384` 100% 逐比特一致 |
| **`T1.5`** | `deltaring-plan::eject`<br/>`bins/deltaring-cli` | 实现一键无损弹出 `eject_rust_cartridge` 及 `deltaring-cli`（`compile` / `inspect` / `eject`）完整闭环 | 审查生成源码是否彻底消除显式 `'a` 生命周期、`Pin` 与私有类型泄漏；守住 `deltaringd` `release-edge` `< 25 MB` 体积红线 | 导出 `.rs` 源码自动编译一次通过且输出与解释执行逐比特一致；`deltaringd` 边缘体积 `< 25 MB` |

---

### 阶段 `P2`：DBLog 无锁水位状态机、双模持久状态与恢复闭环（4 个微任务）

- **`T2.1` · 纯算法层 Netflix DBLog 无锁高低水位状态机（`deltaring-connector::dblog`）**：
  - 零 I/O、零 `.await`、纯同步算法状态机，按职责拆分为复合主键分片与自适应分块规划（`dblog::chunk_planner`）、核心配置/游标/水位类型（`dblog::types`，含 `WalMutation::{Upsert, DeleteByKey}` 与分表水位标记 `T:<table_id>:LOW/HIGH:<chunk_id>`）、`xid` 事务暂存与变更路由（`dblog::routing`）、快照/WAL 抵消对账与 Schema 对齐（`dblog::reconcile`）以及 `[LowWatermark, HighWatermark]` 无锁高低水位状态机（`dblog::watermark_machine`）。
  - 通过混沌交错确定性单测证明：全量块与增量流任意交错下零丢行、零重复计数且四本铁账严格守恒。
- **`T2.2` · Mode-B 持久宽表状态与一对多 `StreamJoin`（`deltaring-state` + `deltaring-plan::stdlib_sync::stream_join`）**：
  - `deltaring-state::bloom`：核内前置布隆过滤器（`PrefixBloomFilter`），拦截未命中穿透 LSM 磁盘。
  - `deltaring-state::mode_b` & `deltaring-state::overlay_store`：扩展 `StateStore` 抽象支持 Epoch 级暂存/提交/回滚与 32 组错峰追赶恢复（`prepare_staggered_catchup` / `finish_staggered_catchup`），并通过统一泛型引擎 `EpochOverlayStore<B: KvBackend>` 驱动 `MemStateStore`、`FjallStateStore` 与 `SlateDbStateStore`。
  - `deltaring-state::fjall_store`（默认 Feature `mode-b-fjall`）：纯 Rust 同步嵌入式 LSM 存储 `fjall = 2.11.2`（支持真实 memtable 旋转淘汰 `evict_cold_cache`）。
  - `deltaring-state::slatedb_store`（可选 Feature `cloud-slatedb`）：云原生对象存储后端 `slatedb = 0.18.1` + `foyer = 0.22` + `object_store = 0.14.2` + `tokio`，通过独立 OS 后台线程 `deltaring-slatedb-io` 驱动，调用线程零 `runtime.block_on`。
  - `deltaring-plan::stdlib_sync::stream_join`：一对多对称 DBSP 双流关联算子 `StreamJoinCartridge`，精确发出配对 `-1/+1` 撤回并守恒四本铁账。
- **`T2.3` · 无损快照恢复、`EpochBarrier` 检查点清单与强杀重启 100% 逐比特恢复（`deltaring-core::envelope` + `deltaring-state::snapshot_restore` + `deltaring-ring::checkpoint`）**：
  - `deltaring-core::envelope`：新增 `frame_flags::BROADCAST_VNODE = 1 << 3`，用于控制帧/水位心跳向全部活跃 `VNode` 广播扇出。
  - `deltaring-state::snapshot_restore`：无损 Parquet 快照恢复，预解析类型化列引用实现零每行堆分配，完整重建 `VNodeState` 数据列、实体索引、`extra_slots` 与 `deltaring.vnode_headers.v1` 元数据（`scalars_i64`、`meta_blobs`）。
  - `deltaring-ring::checkpoint`：`CheckpointManifest` 原子绑定源位点 + 32 组错峰 Parquet 快照 + Mode-B Epoch 水位 + 四本铁账，配合 32 组错峰追赶恢复机制，随机强杀重放与无故障连续运行 `100%` 逐比特一致。
- **`T2.4` · PostgreSQL WAL 逻辑复制 $\to$ Parquet(ALP) 入湖管道 + 内存硬背压 + 可选 Linux `jemalloc`（`deltaring-connectors::postgres` + `deltaring-ring::alp_export` + `deltaring-ring::backpressure` + `bins/deltaringd`）**：
  - `deltaring-connectors::postgres`：纯 Safe Rust 实现 PostgreSQL 逻辑复制协议（`'w'` XLogData、`'k'` PrimaryKeepalive、`'r'` StandbyStatusUpdate）与 `pgoutput` v1 二进制解码器（替代被禁用的 `pg_replicate = "0.1"`），并内置单槽 `> 200` 表多路复用器（WAL Multiplexer）。
  - `deltaring-ring::alp_export`：基于 `parquet 60.2` 原生 `Encoding::ALP` 的浮点赞湖写出器（对 `Float32`/`Float64` 列执行 `set_column_dictionary_enabled(col_path, false)` + `set_column_encoding(col_path, Encoding::ALP)`）。
  - `deltaring-ring::backpressure`：`75% / 88%` 物理内存水位信用背压控制器，保障 `4C8G` 约束下 200+ 表混流零 OOM。
  - `bins/deltaringd`：通过可选且仅限 Linux 的 `jemalloc` Feature 挂载 `tikv-jemallocator = 0.7`（不纳入默认 Features），确保默认/边缘裁剪版 `deltaringd` 零 `tokio`、零 `datafusion-*` 且体积 `< 25 MB`。

---

### 阶段 `P3`：`5ms` Wasm 零拷贝热挂载沙箱与限流异步外呼（2 个微任务）

- **`T3.1` · `deltaring-wasm` 宿主沙箱、受控 Arrow C ABI 零拷贝桥与热挂载闭环（`deltaring-wasm` + `deltaring-plan` 可选 `wasm` + `deltaring-cli validate-wasm`）**：
  - `crates/deltaring-wasm`：以 `ffi_guard.rs`（含注释总行数 `<= 150` 行，单测置于文件外部）作为全仓与 `deltaring-state::prefetch.rs` 并列的**第 2 个激活 `unsafe` 物理隔离模块**；所有同级模块（`abi.rs`、`engine.rs`、`cartridge.rs`）一律强制 `#![forbid(unsafe_code)]`。
  - 基于统一锁定的 `arrow-array` / `arrow-data` / `arrow-schema` `60.2`（`features = ["ffi"]`，crates.io 无独立 `arrow-ffi` 包）与 `wasmtime = 34.0.2`（最小原生 AOT 底座 `["runtime", "std"]`，零 `tokio` / `component-model` / `gimli` / `rayon` / `gc`，通过可切换 Feature `jit = ["wasmtime/cranelift", "wasmtime/wat"]` 提供 JIT+WAT；如需 Pulley 字节码执行则另行按需启用）。
  - 宿主借用 Guest Arrow C Data Interface 切片期间强制锁死 Guest `memory.grow` 防止 UAF；单插件 Trap、Fuel 耗尽或非法 FFI 输出自动通过 `1-bit dlq_mask`（`DlqErrorCode::WasmTrap = 6`）旁路降级，严禁拖垮同进程其余管道；热替换耗时 `< 5 ms`（仅在测试或 CLI 基准命令内计时，算子热路径零墙钟）。
  - `crates/deltaring-plan`：提供与 `df-bridge` 解耦的可选特性 `wasm = ["dep:deltaring-wasm"]` 与 `wasm-jit = ["wasm", "deltaring-wasm/jit"]`，暴露 `OperatorRegistry::with_wasm_loader(...)` 装载 Wasm 插件算子。
  - `bins/deltaring-cli`：新增 `validate-wasm` 子命令，支持离线校验 `.wasm`/`.wat` 插件 ABI 合规性与 `< 5 ms` 热替换基准测试。
- **`T3.2` · `deltaring-gateway::async_batch` 微批外呼、L0 确定性录制缓存与会话预算硬封顶**：
  - 纯同步内核模块（默认编译，零 `tokio`、零 `.await`、零系统墙钟）：`cache.rs`（L0 确定性 `(input_hash -> response)` 缓存）、`budget.rs`（并发上限、单会话调用配额硬封顶与降级策略）、`replay_cartridge.rs`（离线回测确定性重放卡带）。
  - 可选特性 `async-callout = ["dep:tokio"]`（严禁纳入默认 Features）：解锁 `operator.rs`（`AsyncBatchOperator` 微批异步外呼算子），内置有界并发、超时/超配额自动降级路由至 `DlqErrorCode::ExternalCalloutDegraded = 7` 以及 L0 缓存直写，保障生产限流防击穿与回测 100% 确定性重放。

---

### 阶段 `P4`：外围生态伪装、长尾连接器与分布式 Fugue 集群（3 个微任务）

- **`T4.1` · `deltaringd` 控制面与标准协议伪装**：
  - `deltaring-gateway::pgwire_srv/`：纯 Safe Rust 实现 PostgreSQL v3 线协议与系统表路由（零 `pgwire` / `aws-lc-rs`），将管道控制、实时指标与四本铁账映射为标准系统表。
  - `deltaring-gateway::flight_mesh/`（可选 `flight` 特性）：基于锁定 `arrow-flight = 60.2` + `tonic = 0.14.9`（无 `tls-*`）的 Arrow Flight SQL 控制面与零拷贝流服务端。
  - `bins/deltaringd::control_plane.rs`（可选 `control-plane` 特性）：聚合 `tokio`、`deltaring-gateway/flight`、`deltaring-connectors/lakehouse-cloud` 与 `deltaring-plan/sql-compiler`；默认与 `release-edge` 构建保持零 `tokio`、零 `datafusion-*` 且 `< 25 MB`。
- **`T4.2` · 异构连接器与入湖提交器**：
  - `deltaring-connector::bridges::ipc_sidecar.rs`：基于 `arrow-ipc = 60.2` 的进程外 IPC Sidecar 隔离桥接。
  - `deltaring-connector::bridges::adbc_bridge.rs`：基于 `adbc_core = 0.25` 的标准数据库源/汇端口。
  - `deltaring-connectors::kafka.rs`：纯 Safe Rust 分区位点与微批拉取/提交端口（严禁 `rdkafka`）。
  - `deltaring-connectors::lakehouse/`：纯同步元数据与清单构建器 + 可选 `lakehouse-cloud` 特性基于 `object_store = 0.14.2` 的原子入湖提交器（严禁 `iceberg` / `opendal`）。
- **`T4.3` · 分布式 Arrow Flight Shuffle、Fugue 热迁移与数据倾斜局部预聚合**：
  - `deltaring-ring::skew_combiner.rs`：纯同步 Heavy-Hitter 识别与局部预聚合（零 `.await`、零系统墙钟）。
  - `deltaring-ring::fugue.rs`：纯同步确定性 `65,536` `VNode` 在线热迁移状态机（零 `.await`、零系统墙钟）。
  - `deltaring-gateway::flight_mesh/`（可选 `flight` 特性）：跨节点 Arrow Flight Shuffle 传输层。
