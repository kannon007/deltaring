# DeltaRing — 工程目录架构、依赖 DAG 与安全边界规范

> **设计原则**：采用严格的 **Rust 微内核单向无环分层（Layered DAG）** 与单作业进程运行模型（`deltaring run <job.yaml|job.pb>`），确保任何外部贡献者都能在 3 分钟内摸清全部职责边界。

---

## 一、 顶层目录全景树

```text
deltaring/
├── .github/workflows/ci.yml        # GitHub Actions 跨平台 CI（Ubuntu + Windows，含边缘 < 25 MiB 体积与自检）
├── LICENSE                         # Apache-2.0 开源许可证
├── README.md / README.zh-CN.md     # 中英文项目概览、单作业快速上手与全量 CLI 手册
├── AGENTS.md / CLAUDE.md           # AI 与贡献者最高架构不变量规范
├── Cargo.toml / rust-toolchain.toml# Workspace 唯一锁版本与 <25 MB release-edge 裁剪 Profile
├── proto/
│   └── deltaring_plan.proto        # 物理拓扑 PipelineTopology 与 b"DRJ1" CompiledJob 协议
├── crates/
│   ├── deltaring-core/             # [L0 原语层] 64B FrameEnvelope、DeltaBatch、StringView 归一、DeterministicHasher64、Z-Weight 抵消、五项守恒账本、1-bit DLQ
│   ├── deltaring-state/            # [L1 状态层] VNodePagedColumn<T>、fs_atomic(原子写+Unix父目录fsync)、RawTable+FreeList、ROF预取(prefetch.rs)、
│   │                               #             bloom、EpochOverlayStore<B>、FjallStateStore(含 PART_SCRATCH 无缓冲溢写)、SlateDbStateStore、snapshot_restore
│   ├── deltaring-ring/             # [L1 调度层] rtrb SPSC、纯同步绑核执行器(受检排空+256条账本封顶)、checkpoint_staged(两步暂存发布)、checkpoint_gc、
│   │                               #             ALP/ByteStreamSplit 导出、75%/88% 背压、skew_combiner、fugue 状态机
│   ├── deltaring-plan/             # [L2 编译层] ANSI SELECT 有状态 SQL 编译器(INNER/LEFT/AS OF/TUMBLE/HOP/ROW_NUMBER + DlqSafeExpr)、Protobuf 装配、
│   │                               #             一键 Eject、stdlib_sync/(含 State TTL 与 SIDE_RCNT)、stdlib_quant/、privacy_mask(C2 跨表脱敏)
│   ├── deltaring-wasm/             # [L2 沙箱层] Wasmtime 5ms 热挂载宿主：ffi_guard.rs(<=150 行唯一 unsafe) + #![forbid(unsafe_code)] 的 ABI v1/v2(多列+每瓦片 reset_arena)
│   ├── deltaring-connector/        # [L2 连接器底座] 零具体数据库协议：model/cursor/source_api/sink_api、VoqCoordinator(PART_SCRATCH+因果FIFO)、lowering、
│   │                               #                 fingerprint(65,536桶)、schema_planner + new_column_guard(C2)、dblog/、bridges/(ADBC隔离+Sidecar)、
│   │                               #                 job/(零依赖严格YAML1.2+脱敏+status.json)、runner/(JobRunner/split_pool/backfill_bg/retry/recover/dlq_store/reconcile/shadow_diff/resource_guard)
│   ├── deltaring-connectors/       # [L2 薄插件集合] 互不引用、Feature 隔离：auth_crypto/scram/tcp_util/http_sync/http_callout(P4)、formats/(5类流编解码)、
│   │                               #                 postgres/(SCRAM/MD5+ctid分页+pgoutput v2+COPY BINARY 2PC)、mysql/(GTID/MariaDB/Zstd Binlog/XA)、
│   │                               #                 kafka/(纯Rust线协议+SASL+压缩+事务)、lakehouse/(Iceberg v2/REST/S3 SigV4/隐藏分区/Parquet-CSV/C4合并)、
│   │                               #                 olap/(StarRocks/Doris HA)、clickhouse/(ArrowStream+CollapsingMergeTree Z-set)、mongodb/(OP_MSG+BID Decimal128)、dialects/(Oracle/MSSQL)
│   └── deltaring-gateway/          # [L2 外呼与可选协议层] 默认仅构建纯同步 async_batch/(3-Pass微批执行器+L0录播缓存+预算封顶)；pgwire_srv/flight_mesh 收敛在 legacy-pgwire/flight 可选特性
├── bins/
│   ├── deltaringd/                 # [L3 单作业执行器] `deltaringd run <job.yaml|job.pb>`（批完 exit(0)，流前台运行+SIGTERM/SIGHUP；--no-default-features 零 tokio/datafusion/gateway 且 < 25 MB）
│   ├── deltaring-cli/              # [L3 完整工具链] `deltaring run/dry-run/diff/status/doctor/recover-table/dlq/reconcile/compact/shadow-diff/compile/inspect/eject/validate-wasm`
│   └── deltaring-mongo-sidecar/    # [L3 独立 Sidecar] 纯 Safe Rust MongoDB 进程外 Worker（OP_MSG + SCRAM-SHA-256 + Change Streams + bulkWrite）
├── examples/
│   └── wasm-guest-v2/              # Wasm 多列 ABI v2 极简 Rust 客户机示例模板
├── scripts/
│   ├── verify_release_gates.ps1    # 全自动发版门禁（静态红线、Clippy、边缘体积、T4 长稳、T5 基准与 6 大真容器）
│   ├── release_gate_thresholds.json# 性能与体积防退化阈值
│   └── run_all_local_real_tests.ps1# 本地全量真实测试与 `--tmpfs` 容器清理入口
└── docs/                           # [单一事实源 SSOT] 架构规范、产品成熟度清单、Sidecar 协议与真实集成测试台账
```

---

## 二、 Crate 依赖单向无环图（Strict Dependency DAG）

严禁跨层反向引用或同层循环依赖：

```mermaid
flowchart TD
    CLI["bins/deltaring-cli (L3)"] --> DAEMON["bins/deltaringd (L3)"]
    CLI --> PLAN["deltaring-plan (L2)"]
    CLI --> GW["deltaring-gateway (L2)"]
    CLI --> CORE["deltaring-core (L0)"]

    SIDE["bins/deltaring-mongo-sidecar (L3)"] --> CONNS["deltaring-connectors (L2)"]
    SIDE --> CONN["deltaring-connector (L2)"]

    DAEMON --> PLAN
    DAEMON --> CONNS
    DAEMON --> CONN
    DAEMON -. "optional: callout" .-> GW
    DAEMON --> WASM["deltaring-wasm (L2)"]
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
1. **`deltaring-core` 零 I/O、零异步禁令**：仅含内存帧、列存校验与代数原语；原子文件写与父目录 `fsync` 归口 `deltaring-state::fs_atomic`。
2. **`deltaring-ring` 核内零 `.await` / 零物理墙钟禁令**：绑核计算线程仅消费 `FrameEnvelope.watermark_ts` 逻辑事件时间。
3. **单一底座锁死与禁令清单**：全 Workspace 唯一锁定 `arrow-*` / `parquet = 60.2`、`datafusion-* = 56.0.0`、`object_store = 0.14.2`、`fjall = 2.11.2`、`slatedb = 0.18.1`、`foyer = 0.22`、`wasmtime = 34.0.2`、`adbc_core = 0.25`、`prost / prost-types = 0.14`、`tonic = 0.14.9`（禁 `tls-*`）、`socket2 = 0.6`、`snap = 1.1`、`zstd = 0.14`、`lz4_flex = 0.14`；**永久禁止** `iceberg`、`apache-avro`、`rdkafka`、`pgwire`、`serde_yaml`、`reqwest`、`hyper`、`openssl`、`rustls`、`native-tls`、`aws-lc-rs`。`cargo tree -d --workspace --all-features` 保持核心栈零版本分裂。

### Feature 裁剪与边缘体积隔离矩阵

| Crate / Bin | Default Features | Opt-in Features | 架构隔离目的 |
| :--- | :--- | :--- | :--- |
| `deltaring-state` | `["mode-b-fjall"]` | `cloud-slatedb` (`slatedb`, `foyer`, `object_store`, `tokio`) | 默认纯同步嵌入式 `fjall` 零 `tokio`；云对象存储后端隔离在可选特性内 |
| `deltaring-plan` | `["df-bridge"]` | `sql-compiler` (`datafusion-sql`, `datafusion-optimizer`)、`wasm`、`wasm-jit` | `bins/deltaringd` 边缘态零 `datafusion-*` |
| `deltaring-wasm` | `["jit"]` | `jit` (`wasmtime/cranelift`, `wasmtime/wat`) | `--no-default-features` 剥离 Cranelift/WAT，回退轻量原生 AOT 运行时 |
| `deltaring-connector` | `[]` | 无（纯同步底座，零 `tokio`、零具体 DB 协议） | 收口单作业模型、VOQ、三路下降、同态指纹、死信仓、对账修复与影子沙盒 |
| `deltaring-connectors` | `["postgres", "mysql", "mongodb", "lakehouse", "olap", "formats", "kafka", "dialects"]` | `lakehouse-cloud` (`lakehouse`, `dep:object_store`, `dep:tokio`) | 插件按需编译，默认零 `tokio`；纯同步 S3 SigV4 与 REST Catalog 不依赖异步栈 |
| `deltaring-gateway` | `[]` | `async-callout`、`legacy-pgwire`、`pg-server`、`flight` | 默认仅编译纯同步 `async_batch`（L0 录播缓存 + 3-Pass 微批执行器），零 `tokio` |
| `bins/deltaringd` | `["wasm-jit", "callout"]` | `wasm`、`wasm-jit`、`callout`、`sql-compiler`、`lakehouse-cloud`、`jemalloc`（仅 Linux） | `--no-default-features`（`release-edge`）零 `tokio` / 零 `datafusion-*` / 零 `deltaring-gateway`，实测 **`19.51 MiB < 25 MiB`** |
| `bins/deltaring-cli` | `[]` | 启用 `deltaringd/{sql-compiler, wasm-jit, callout}` | 完整开发运维与商业 CLI 工具链，零重复编排代码 |
| `bins/deltaring-mongo-sidecar` | `[]` | 独立纯 Safe Rust 二进制 | 进程外隔离 MongoDB 驱动，实测 **`7.84 MiB`** |

---

## 三、 模块文件粒度与 `unsafe` 物理隔离红线

1. **防上帝文件铁律**：全仓每个生产 `.rs` 文件目标 `<= 400` 行（硬上限 `700` 行，不含 `#[cfg(test)]`），发版门禁 `verify_release_gates.ps1` 强制卡住 `OVER_400_COUNT=0`。
2. **`unsafe` 物理隔离墙**：
   - 除以下 2 个受控文件外，全仓全部模块顶部强制 `#![forbid(unsafe_code)]`：
     1. `crates/deltaring-state/src/prefetch.rs`（`48` 行 `<= 150` 行）：封装 `x86_64` / `aarch64` CPU 缓存预取指令与安全回退；
     2. `crates/deltaring-wasm/src/ffi_guard.rs`（`133` 行 `<= 150` 行）：封装 `Arrow C Data Interface` 跨 Wasm 线性内存只读借用与 `memory.grow` 重入锁。
