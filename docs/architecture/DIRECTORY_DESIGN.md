# DeltaRing — 工程目录架构、依赖 DAG 与安全边界规范

> **设计原则**：采用严格的 **Rust 微内核单向无环分层（Layered DAG）** 与清晰目录隔离（`docs/`、`scratch/`、`data/`），确保任何外部贡献者都能在 3 分钟内摸清全部职责边界。

---

## 一、 顶层目录全景树

```text
deltaring/
├── .github/workflows/ci.yml    # GitHub Actions 跨平台 CI（Ubuntu + Windows）
├── LICENSE                     # Apache-2.0 开源许可证
├── README.md                   # 项目概览与快速上手指南
├── AGENTS.md                   # [AI 宪法] 全端 Agent 最高行为准则、架构不变量与防坑红线
├── CLAUDE.md                   # [AI 宪法] Claude Code 入口（单向引用 @AGENTS.md）
├── Cargo.toml                  # [构建根] Workspace 成员、全局 Lints、依赖唯一锁版本与 <25MB 边缘裁剪 Profile
├── rust-toolchain.toml         # [工具链] 锁定 Rust Stable + rustfmt + clippy
├── proto/
│   └── deltaring_plan.proto      # [契约层] 客户端优化器 -> 服务端 deltaringd 的唯一物理拓扑 DAG 协议
├── crates/                     # [微内核自研 Crates，严守约 1.3 万行总预算]
│   ├── deltaring-core/           # [L0 原语层] 64B FrameEnvelope(含 frame_flags::BROADCAST_VNODE)、DeltaBatch、view_norm.rs(Utf8View/BinaryView 归一化)、Z-Weight 抵消、四本铁账、
│   │                           #             DlqErrorCode::{WasmTrap, ExternalCalloutDegraded}、CartridgeContract
│   ├── deltaring-state/          # [L1 状态层] VNodePagedColumn<T>(32组错峰CoW)、VNodeState::state_tag()、RawTable+FreeList、ROF预取、temp_dir.rs(ScopedTempDir)、
│   │                           #             bloom.rs(PrefixBloomFilter)、mode_b.rs(StateStore+KvBackend+MemStateStore)、
│   │                           #             overlay_store.rs(EpochOverlayStore<B> 统一暂存/Undo/错峰追赶)、
│   │                           #             fjall_store.rs(mode-b-fjall)、slatedb_store.rs(cloud-slatedb 独立OS线程)、snapshot_restore.rs
│   ├── deltaring-ring/           # [L1 调度层] rtrb 无等待 SPSC、绑核纯同步事件循环(executor.rs 含 committed_z_weights 并行保留 DBSP 撤回权重)、自适应攒批、空闲水位心跳、
│   │                           #             checkpoint.rs(CheckpointManifest+32组追赶恢复)、alp_export.rs(ParquetFloatEncoding: ByteStreamSplit 外部互通默认 + Plain + 原生 Encoding::ALP)、
│   │                           #             backpressure.rs(75%/88% 信用背压)、skew_combiner.rs(Heavy-Hitter 局部预聚合)、
│   │                           #             fugue.rs(65,536 VNode 确定性热迁移状态机)
│   ├── deltaring-plan/           # [L2 编译层] DataFusion 优化器/表达式桥接、Protobuf DAG 装载、可选 wasm Feature(OperatorRegistry::with_wasm_loader)、
│   │                           #             一键 Eject、stdlib_sync/(含 stream_join.rs 与 stream_join_codec.rs 支持完整标量/时间/Decimal128(p,s) 规范类型) & stdlib_quant/
│   ├── deltaring-wasm/           # [L2 沙箱层] (Phase-3 解锁) Wasmtime 5ms 热挂载宿主与受控 Arrow C ABI 零拷贝桥：
│   │                           #             ffi_guard.rs(<=150 总行唯一 unsafe 文件) + #![forbid(unsafe_code)] 的 abi.rs、engine.rs、cartridge.rs
│   ├── deltaring-connector/      # [L2 连接器引擎] 零具体数据库协议：model.rs(LogicalType/TableSpec/ChangelogBatch)、cursor.rs(单调游标+InFlightEpochFence)、
│   │                           #             source_api.rs(SplitEnumerator/SplitReader/MultiplexedCdcStream)、sink_api.rs(SinkSchemaAdmin/TransactionalTableSink)、
│   │                           #             coordinator.rs + coordinator_ingest.rs + coordinator_codec.rs(VOQ 表级隔离/PriorSafeMark 全局安全水位/Arrow IPC 溢写)、
│   │                           #             lowering.rs(三路按需下降+主键墓碑识别)、fingerprint.rs(VNode 模 2^64 同态指纹)、schema_planner.rs、dblog/、bridges/、
│   │                           #             runner/(pipeline_runner/snapshot_runner/voq_driver/epoch_writer/partial_fold/coercion/coercion_num/checkpoint_store)
│   ├── deltaring-connectors/     # [L2 薄插件集合] 互不引用、Feature 按需编译：postgres/(离线游标分片+pgoutput+COPY BINARY 2PC)、
│   │                           #             mysql/(wire/auth_codec/rsa_oaep/json_bin/types/source/split_cursor/binlog/binlog_stream/binlog_row/binlog_cell/binlog_sql/sink/sink_sql/sink_ddl)、
│   │                           #             mongodb/(id_codec/doc_normalizer/bulk_write/backend/worker IPC Sidecar 双向连接器)、
│   │                           #             lakehouse/(Iceberg v2 + 可选 lakehouse-cloud)、olap/(StarRocks/Doris 2PC + DDL)、kafka/、dialects/(MSSQL/Oracle)
│   └── deltaring-gateway/        # [L2 服务网关层] pgwire_srv/(PG v3 线协议与系统表)、flight_mesh/(可选 flight 经 arrow-flight 60.2 + tonic 0.14.9)、
│                               #             async_batch/(纯同步 L0 缓存/配额预算/回放卡带 + 可选 async-callout 微批外呼)
├── bins/
│   ├── deltaringd/               # [L3 服务端] 多租户零重启流批守护进程（内存 Arena 水位管控；可选 control-plane 特性启用 control_plane.rs 承载 PG Wire 与 Arrow Flight SQL，默认/边缘构建零 tokio、零 datafusion-*）
│   └── deltaring-cli/            # [L3 客户端] YAML/SQL 拓扑编译校验、deltaring eject 代码导出与 validate-wasm 离线 ABI/热替换校验工具
├── tests/                      # [验收层] 跨模块集成测试：流批 100% 逐比特对齐、四本铁账守恒、脏数据/DDL 混沌测试
├── benches/                    # [证伪层] Phase-0 端到端 P99 延迟、百万 Key 滑窗吞吐与错峰快照内存波动基准
├── docs/                       # [单一事实源 SSOT]
│   ├── REQUIREMENTS_AND_ROADMAP.md     # 结构化需求、红队 5 大修正与四阶段边界
│   ├── PHASE0_FALSIFICATION.md         # Phase-0 实测证伪门控台账
│   └── architecture/
│       ├── CONNECTOR_ARCHITECTURE.md   # N×M 异构连接器分层设计（底层引擎 vs 薄插件切分）
│       ├── DIRECTORY_DESIGN.md         # 本文件：目录规范、依赖 DAG 与安全边界
│       └── deltaring_v3_0.md       # 原始架构设计说明书母本
├── data/                       # [本地隔离] 压测数据样本、Parquet 回放文件与本地状态快照（.gitignore 隔离）
└── scratch/                    # [防污沙盒] 一次性探索脚本、火焰图与临时实验记录（.gitignore 隔离，禁入 Git）
```

---

## 二、 Crate 依赖单向无环图（Strict Dependency DAG）

严禁跨层反向引用或同层循环依赖：

```mermaid
flowchart TD
    CLI["bins/deltaring-cli (L3)"] --> PLAN["deltaring-plan (L2)"]
    CLI -. "T3.1: validate-wasm (jit)" .-> WASM["deltaring-wasm (L2)"]
    CLI --> CORE["deltaring-core (L0)"]

    DAEMON["bins/deltaringd (L3)"] --> PLAN
    DAEMON --> CONNS["deltaring-connectors (L2)"]
    DAEMON --> CONN["deltaring-connector (L2)"]
    DAEMON --> GW["deltaring-gateway (L2)"]
    DAEMON --> WASM
    DAEMON --> RING["deltaring-ring (L1)"]
    DAEMON --> STATE["deltaring-state (L1)"]
    DAEMON --> CORE

    PLAN -. "optional: wasm" .-> WASM
    PLAN --> STATE
    PLAN --> RING
    PLAN --> CORE

    CONNS --> CONN
    CONNS --> STATE
    CONNS --> RING
    CONNS --> CORE

    CONN --> STATE
    CONN --> RING
    CONN --> CORE

    GW --> STATE
    GW --> RING
    GW --> CORE

    WASM --> STATE
    WASM --> RING
    WASM --> CORE

    RING --> STATE
    RING --> CORE

    STATE --> CORE
```

### 硬性边界禁令
1. **`deltaring-core` 零 I/O、零异步运行时禁令**：`deltaring-core` 严禁依赖 `tokio`、`object_store`、`rdkafka` 或任何网络/磁盘库，保持极简纯内存数据结构与代数原语。
2. **`deltaring-ring` 核内零 `.await` / 零物理墙钟禁令**：绑核计算线程内部严禁运行异步 Executor，所有算子推进仅消费 `FrameEnvelope.watermark_ts` 逻辑事件时间。
3. **单一存储、列存与 RPC 底座禁令**：全 Workspace 仅允许通过根 `Cargo.toml` `[workspace.dependencies]` 引用**唯一版本**的 `arrow-*`（含 `arrow-array` / `arrow-data` / `arrow-schema` `features = ["ffi"]`，无 `arrow-ffi` 包；含 `arrow-ipc = 60.2` 与 `arrow-flight = 60.2`） / `parquet = 60.2`、`datafusion-* = 56.0.0`、`object_store = 0.14.2`、`fjall = 2.11.2`、`slatedb = 0.18.1`、`foyer = 0.22`、`tikv-jemallocator = 0.7`、`wasmtime = 34.0.2`（最小非异步 `["runtime", "std"]` 底座，JIT 通过 `jit` Feature 开关）、`adbc_core = 0.25`、`prost = 0.14` / `prost-types = 0.14`、`tonic = 0.14.9`（严禁启用 `tls-*` 特性）与 `futures = 0.3`；**永久禁止**引入 `iceberg`、`apache-avro`、`rdkafka`、`pgwire`（及连带 `opendal`、`aws-lc-rs`、`rustls`、`native-tls`、`openssl`）。`cargo tree -d --workspace --all-features` 必须确保 `arrow-*`、`parquet`、`datafusion-*`、`object_store`、`wasmtime`、`tonic` 与 `prost` 零版本分裂。

### Feature 裁剪与边缘体积隔离矩阵

| Crate | Default Features | Opt-in Features | 架构隔离目的 |
| :--- | :--- | :--- | :--- |
| `deltaring-state` | `["mode-b-fjall"]` | `cloud-slatedb` (`slatedb`, `foyer`, `object_store`, `tokio`) | 默认同步嵌入式 `fjall` 零 `tokio`；将云对象存储与异步运行时严格隔离在 `cloud-slatedb` 可选特性内 |
| `deltaring-plan` | `["df-bridge"]` | `sql-compiler` (`datafusion-sql`, `datafusion-optimizer`)、`wasm` (`dep:deltaring-wasm`，独立于 `df-bridge`)、`wasm-jit` (`wasm`, `deltaring-wasm/jit`) | `bins/deltaringd` 以 `default-features = false` 依赖，确保默认/边缘 `deltaringd` 零 `datafusion-*` 依赖且 `< 25 MB` |
| `deltaring-wasm` | `["jit"]` | `jit` (`wasmtime/cranelift`, `wasmtime/wat`) | 默认启用 JIT+WAT，零 `tokio` / 零 `datafusion-*`；`--no-default-features` 彻底剥离 Cranelift 与 WAT，回退为极简原生 AOT 运行时（`["runtime", "std"]`，如需 Pulley 字节码执行可另行按需引入） |
| `deltaring-connector` | `[]` | 无（纯同步底层连接器引擎，依赖 `arrow-ipc`、`adbc_core`、`parquet`，严格零 `tokio`） | 收口统一 IR、游标分片协议、VOQ 隔离协调、三路下降、同态指纹、Schema 规划、`dblog` 与通用宿主桥 |
| `deltaring-connectors` | `["postgres", "mysql", "mongodb", "lakehouse", "olap", "kafka", "dialects"]` | `lakehouse-cloud` (`lakehouse`, `dep:object_store`, `dep:tokio`) | 各数据源/下游薄插件物理隔离，默认零 `tokio`；仅云端对象存储入湖按需开启 `lakehouse-cloud` |
| `deltaring-gateway` | `[]` | `async-callout` (`dep:tokio`)、`pg-server` (`dep:tokio`)、`flight` (`pg-server`, `dep:arrow-flight`, `dep:tonic`, `dep:prost`, `dep:prost-types`, `dep:futures`, `dep:tokio`, `dep:bytes`) | 默认纯同步 `pgwire_srv` 编解码与 `async_batch` 缓存/配额核零 `tokio`；PG TCP 服务端、外呼与 Arrow Flight 分别隔离在独立可选特性内 |
| `bins/deltaringd` | `["wasm-jit"]` | `wasm-jit` (`deltaring-wasm/jit`)、`jemalloc`（仅 `cfg(target_os = "linux")` 生效 `tikv-jemallocator = 0.7`）、`control-plane` (`dep:tokio`, `deltaring-gateway/flight`, `deltaring-connectors/lakehouse-cloud`, `deltaring-plan/sql-compiler`) | `deltaring-plan` 与 `deltaring-wasm` 均以 `default-features = false` 依赖：默认与 `--no-default-features`（`release-edge`）均保持**零 `tokio`、零 `datafusion-*`** 且硬保 `< 25 MB` 红线；仅显式启用 `control-plane` 时接入完整控制面 |
| `bins/deltaring-cli` | `[]` | 控制面二进制（依赖 `deltaring-plan/sql-compiler`，`T3.1` 接入 `deltaring-wasm/jit` 支撑 `validate-wasm`） | 与服务端 `deltaringd` 体积完全物理隔离，离线完成 SQL 编译与 `.wasm`/`.wat` 校验 |

---

## 三、 模块文件粒度与 `unsafe` 物理隔离红线

1. **防上帝文件铁律（No God Files）**：单个生产 `.rs` 源文件目标控制在 `<= 400` 行，**硬上限不得超过 `700` 行**（不含纯测试模块）；超出时必须按状态机、算子或协议职责拆分子模块。
2. **`unsafe` 物理隔离墙**：
   - **`deltaring-core`、`deltaring-ring`、`deltaring-plan`、`deltaring-connector`、`deltaring-connectors`、`deltaring-gateway`、`bins/deltaringd`、`bins/deltaring-cli`** 顶部全部强制声明 `#![forbid(unsafe_code)]`；`deltaring-wasm` 中除 `ffi_guard.rs` 外的全部同级模块（`abi.rs`、`engine.rs`、`cartridge.rs`）同样强制声明 `#![forbid(unsafe_code)]`。
   - **全仓（含 Phase-3 / Phase-4）最多且仅允许以下 2 个文件包含受控 `unsafe`**（Phase-4 零新增 `unsafe`；每处 `unsafe` 块必附完整 `// SAFETY:` 证明与独立单元测试）：
     1. `crates/deltaring-state/src/prefetch.rs`（`<= 150` 行）：封装 `x86_64` / `aarch64` CPU 缓存预取指令，其余架构提供安全空操作回退；
     2. `crates/deltaring-wasm/src/ffi_guard.rs`（**含注释总行数 `<= 150` 行**，单测置于文件外部）：封装 `Arrow C Data Interface` 跨 Wasm 线性内存只读借用守卫，借用期间锁死 Guest `memory.grow` 重入。
