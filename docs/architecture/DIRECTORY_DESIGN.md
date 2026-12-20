# DeltaRing — 工程目录架构、依赖 DAG 与安全边界规范

> **设计原则**：采用严格的 **Rust 微内核单向无环分层（Layered DAG）**、速度优先统一构建（`--profile release-max`）与单作业进程运行模型（`deltaring run <job.yaml|job.pb>`），确保任何外部贡献者都能在 3 分钟内摸清全部职责边界。

---

## 一、 顶层目录全景树

```text
deltaring/
├── .github/workflows/              # GitHub Actions：ci.yml（Ubuntu+Windows 依赖守卫/Clippy/全测/自检）、release.yml（多架构发版与 GHCR）、docs.yml（VitePress 部署）
├── Dockerfile / .dockerignore      # 多阶段 Debian 精简镜像（--profile release-max、可选 TARGET_CPU、非 root 与 CA 证书）
├── deploy/systemd/deltaring@.service # 生产加固 systemd 单作业模板（SIGTERM 停机排空 + SIGHUP 热重载）
├── LICENSE                         # Apache-2.0 开源许可证
├── README.md / README.zh-CN.md     # 中英文项目概览、单作业快速上手、云机基准与全量 CLI 手册
├── CHANGELOG.md / CONTRIBUTING.md  # 版本变更日志与开源贡献指南
├── AGENTS.md                       # AI 与贡献者最高架构不变量规范
├── Cargo.toml / rust-toolchain.toml# Workspace 唯一锁版本与 [profile.release-max] 速度优先发布配置
├── proto/
│   └── deltaring_plan.proto        # 物理拓扑 PipelineTopology 与 b"DRJ1" CompiledJob 协议
├── crates/
│   ├── deltaring-core/             # [L0 原语层] 64B FrameEnvelope、DeltaBatch、StringView 归一、DeterministicHasher64、Z-Weight 抵消、五项守恒账本、1-bit DLQ、fmt_util(日期/Decimal格式)
│   ├── deltaring-state/            # [L1 状态层] VNodePagedColumn<T>、fs_atomic(原子写+Unix父目录fsync)、checkpoint_fs + checkpoint_mirror(本地/对象存储双写与读修复)、
│   │                               #             RawTable+FreeList、ROF预取(prefetch.rs)、bloom、EpochOverlayStore<B>、FjallStateStore(含 PART_SCRATCH 无缓冲溢写)、SlateDbStateStore、snapshot_restore
│   ├── deltaring-ring/             # [L1 调度层] rtrb SPSC、纯同步绑核执行器(受检排空+256条账本封顶)、checkpoint_staged(两步暂存发布)、checkpoint_gc、
│   │                               #             ALP/ByteStreamSplit 导出、75%/88% 背压、skew_combiner
│   ├── deltaring-plan/             # [L2 编译层] ANSI SELECT 有状态 SQL 编译器(INNER/LEFT/AS OF/TUMBLE/HOP/ROW_NUMBER + DlqSafeExpr)、Protobuf 装配、
│   │                               #             一键 Eject、stdlib_sync/(含 State TTL 与 SIDE_RCNT)、stdlib_quant/、privacy_mask(硬件加速 C2 跨表脱敏)
│   ├── deltaring-wasm/             # [L2 沙箱层] Wasmtime 5ms 热挂载宿主：ffi_guard.rs(<=150 行唯一 unsafe) + #![forbid(unsafe_code)] 的 ABI v1/v2(多列+每瓦片 reset_arena)
│   ├── deltaring-connector/        # [L2 连接器底座] 零具体数据库协议：model/cursor/source_api/sink_api、VoqCoordinator(PART_SCRATCH+因果FIFO)、lowering(+lowering_compact)、
│   │                               #                 fingerprint(65,536桶位掩码快路径)、schema_planner + new_column_guard(C2)、dblog/、bridges/(ADBC隔离+Sidecar)、
│   │                               #                 job/(yaml-rust2严格YAML1.2 + TlsConfigSpec + s3_spec统一对象存储 + endpoints_m{2..5} + 共享ureq连接池http_agent + 脱敏 + status.json)、
│   │                               #                 runner/(stage_timing七段计时 + table_executor/voq_parallel按表并行池 + 8路并行回填 + pipeline_prepare + checkpoint_store)
│   ├── deltaring-connectors/       # [L2 薄插件集合] 互不引用、Feature 隔离（全纯同步，零 tokio / 零 gRPC）：tls_transport(rustls+64KiB BufReader)、auth_crypto/scram/auth_jwt(RS256)、
│   │                               #                 http_sync/http_callout(ureq)、cdc_buffered、formats/(5类流编解码 + schema_registry/avro_wire/proto_text/sr_codec)、
│   │                               #                 postgres/(TLS+云衍生库cloud_compat/doctor_cloud+pg_stats/COPY BINARY/TEXT+pgoutput v1/v2二进制白名单+COPY BINARY 2PC)、
│   │                               #                 mysql/(TLS+flavor自动识别MariaDB/TiDB/OceanBase/PolarDB+O(1)范围快读+直写Arrow Binlog/GTID/Zstd/XA)、
│   │                               #                 kafka/(纯Rust线协议+TLS+SASL+压缩+事务+sr_wiring)、lakehouse/(统一S3/OSS/COS/R2 s3_auth+Iceberg v2 4路流式写入/REST OAuth2&SigV4&vended creds/Hive files/C4合并/doctor)、
│   │                               #                 olap/(StarRocks/Doris HA)、clickhouse/(4路并行ArrowStream+CollapsingMergeTree)、dialects/(Oracle/MSSQL)、
│   │                               #                 search/(ES/OpenSearch并发_bulk与PIT源)、redis/(RESP2/3流水线+Cluster+Streams CDC)、nats/(JetStream Pull/Publish)、
│   │                               #                 bigquery/(REST Parquet/NDJSON Load & MERGE)、snowflake/(SQL REST v2 & external_s3_stage COPY INTO)、http_sink/(通用REST/Webhook HMAC批量目标)、
│   │                               #                 tests/{s3_dst_simulation.rs,dst/{...,v03_wire_speed_dst.rs},wave_{a,b,c}_*.rs}(DST 与全生态协议测试套件)
│   └── deltaring-gateway/          # [L2 外呼内核层] 专注 async_batch/(3-Pass微批执行器+L0录播缓存+预算封顶；已彻底删除 pgwire_srv 与 flight_mesh 死代码)
├── bins/
│   ├── deltaringd/                 # [L3 单作业执行器] `deltaringd run <job.yaml|job.pb>`（全功能默认+Linux jemalloc；--no-default-features --features wasm-jit,callout 零 tokio）
│   ├── deltaring-cli/              # [L3 完整工具链] `deltaring run/dry-run/diff/status/doctor/recover-table/dlq/reconcile/compact/shadow-diff/compile/inspect/eject/validate-wasm`（含 alloc.rs Linux jemalloc）
│   └── deltaring-mongo-sidecar/    # [L3 独立 Sidecar] 基于官方 `mongodb = "=3.6.0"` + `bson 3.1` 的进程外 MongoDB Worker（TLS + Change Streams + bulkWrite + `--doctor` JSON 探针）
├── examples/
│   ├── jobs/                       # 12 套经 `examples_yaml_validate` 自动校验的生产模板（PG->Iceberg/ES/Redis/BigQuery/Snowflake/PG对账、MySQL->CH/Doris、Kafka->PG/HTTP、Mongo->Iceberg、NATS->Iceberg REST）
│   ├── quickstart/                 # 2 套 3 分钟 Docker Compose 本地实时 CDC Demo（pg-to-iceberg、pg-to-clickhouse）
│   └── wasm-guest-v2/              # Wasm 多列 ABI v2 极简 Rust 客户机示例模板
├── benchmarks/                     # 零依赖 Python 3 端到端压测套件（单表/32表 PG->Iceberg/ClickHouse 对比 Debezium+Kafka，含 MySQL->CH 与 PG->Iceberg S3 跑道）与 GCP 一键环境脚本
├── scripts/
│   ├── verify_release_gates.ps1    # 全自动发版门禁（静态红线、依赖守卫、Clippy、全测、release-max 三二进制自检、T4 长稳、T5 基准与 6 大真容器）
│   ├── release_gate_thresholds.json# 性能与静态指标防退化阈值
│   ├── run_all_local_real_tests.ps1# 本地全量真实测试（含 real_tls_e2e、examples_yaml_validate、Mongo Sidecar 与 `--tmpfs` 容器清理）
│   └── clean_dev_space.ps1         # 本地开发缓存与临时产物清理脚本
└── docs/                           # VitePress 双语文档站（guide/、zh/guide/、.vitepress/）与单一事实源（SSOT）架构/协议/路线/测试台账
```

---

## 二、 Crate 依赖单向无环图（Strict Dependency DAG）

严禁跨层反向引用或同层循环依赖：

```mermaid
flowchart TD
    CLI["bins/deltaring-cli (L3)"] --> DAEMON["bins/deltaringd (L3)"]
    CLI --> PLAN["deltaring-plan (L2)"]
    CLI --> CONNS["deltaring-connectors (L2)"]
    CLI --> CONN["deltaring-connector (L2)"]
    CLI --> WASM["deltaring-wasm (L2)"]
    CLI --> CORE["deltaring-core (L0)"]

    SIDE["bins/deltaring-mongo-sidecar (L3 · mongodb 3.6.0)"] --> CONNS
    SIDE --> CONN

    DAEMON --> PLAN
    DAEMON --> CONNS
    DAEMON --> CONN
    DAEMON -. "optional: callout" .-> GW["deltaring-gateway (L2)"]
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

### 硬性边界与依赖守卫清单
1. **`deltaring-core` 零 I/O、零异步禁令**：仅含内存帧、列存校验与代数原语；原子文件写与父目录 `fsync` 归口 `deltaring-state::fs_atomic`。
2. **`deltaring-ring` 核内零 `.await` / 零物理墙钟禁令**：绑核计算线程仅消费 `FrameEnvelope.watermark_ts` 逻辑事件时间。
3. **单一底座锁死与永久禁用依赖**：
   - 全 Workspace 唯一锁定 `arrow-*` / `parquet = 60.2`、`datafusion-* = 56.0.0`、`object_store = 0.14.2`（`CORE_SPLITS=0`），`fjall = 2.11.2`、`slatedb = 0.18.1`、`foyer = 0.22`、`wasmtime = 34.0.2`、`adbc_core = 0.25`、`prost / prost-types = 0.14`；
   - 统一纯 Rust TLS/HTTP 与加速基础库：`rustls = 0.23`（仅 `ring` 后端）、`ureq = 3.6`（`rustls-no-provider` + `rustls-webpki-roots`，禁 `gzip`）、`sha2`/`sha1`/`md-5`/`hmac`/`pbkdf2`/`rsa`/`subtle`/`crc32c`/`crc32fast`、`yaml-rust2 = 0.13`；
   - **全仓 `--all-features` 硬门禁永久禁止（`FORBIDDEN_ALL=0`）**：`aws-lc-rs`、`aws-lc-sys`、`openssl-sys`、`rdkafka-sys`、`tonic`、`arrow-flight`；
   - **禁止直接引入（零直连依赖）**：`iceberg`、`apache-avro`、`pgwire`、`serde_yaml`（仅可选 `cloud-slatedb` 经上游间接传递，默认构建与核心层零引入）、`reqwest`、`hyper`；
   - **严格进程与 Crate 隔离**：`deltaring-core`、`deltaring-ring`、`deltaring-connector`、`deltaring-connectors`、`deltaring-gateway` 与 `deltaringd --no-default-features --features wasm-jit,callout` 的普通依赖树保持 **0 `tokio`/`mongodb`/`tonic`/`arrow-flight`**；默认 `deltaringd` 与 `deltaring-cli` 保持 **0 `mongodb`/`tonic`/`arrow-flight`**（官方 `mongodb = "=3.6.0"` + `bson 3.1` 仅存在于 `bins/deltaring-mongo-sidecar`）。

### Feature 与构建隔离矩阵

| Crate / Bin | Default Features | Opt-in Features | 架构隔离目的 |
| :--- | :--- | :--- | :--- |
| `deltaring-state` | `["mode-b-fjall"]` | `cloud-slatedb` (`slatedb`, `foyer`, `object_store`, `tokio`) | 默认纯同步嵌入式 `fjall` 零 `tokio`；云对象存储后端隔离在可选特性内 |
| `deltaring-plan` | `["df-bridge"]` | `sql-compiler` (`datafusion-sql`, `datafusion-optimizer`)、`wasm`、`wasm-jit` | SQL 编译器可按需启停；无 `sql-compiler` 时保持零 `tokio` |
| `deltaring-wasm` | `["jit"]` | `jit` (`wasmtime/cranelift`, `wasmtime/wat`) | `--no-default-features` 剥离 Cranelift/WAT，回退轻量原生 AOT 运行时 |
| `deltaring-connector` | `[]` | 无（纯同步底座，零 `tokio`、零具体 DB 协议） | 收口单作业模型、`yaml-rust2`、`TlsConfigSpec`、共享 `ureq` 池、VOQ、三路下降、同态指纹、死信仓、对账修复与影子沙盒 |
| `deltaring-connectors` | `["postgres", "mysql", "mongodb", "lakehouse", "olap", "formats", "kafka", "dialects", "search", "redis", "nats", "cloud_dw", "http_sink"]` | 按需 `--no-default-features --features <...>` 独立裁剪（全纯同步，零 `tokio` / 零 `gRPC` / 零 `apache-avro` / 零 `object_store`） | 插件按需编译，纯同步 `rustls` TLS、`ureq` HTTPS 与 `rsa` RS256 JWT 不依赖异步栈或重型 C/gRPC 驱动 |
| `deltaring-gateway` | `[]` | 无（全纯同步，零 `tokio` / 零 `futures`） | 专注纯同步 `async_batch`（L0 录播缓存 + 3-Pass 微批执行器），已彻底裁剪 `pgwire_srv`、`flight_mesh` 与旧异步外呼 |
| `bins/deltaringd` | `["sql-compiler", "wasm-jit", "callout", "jemalloc"]` | `wasm`、`wasm-jit`、`callout`、`sql-compiler`、`jemalloc`（仅 Linux） | 速度优先默认全功能 + Linux `jemalloc`；`--no-default-features --features wasm-jit,callout` 保持零 `tokio`/零 `datafusion-*` |
| `bins/deltaring-cli` | `["jemalloc"]` | `jemalloc`（仅 Linux，`src/alloc.rs` 挂载） | 完整开发运维与商业 CLI 工具链，零重复编排代码，与 `deltaringd` 共用 `--profile release-max` |
| `bins/deltaring-mongo-sidecar` | `[]` | 独立二进制（`mongodb = "=3.6.0"` + `bson 3.1`） | 进程外严格隔离官方 MongoDB 异步驱动与 TLS，主二进制零 `mongodb` 污染 |

---

## 三、 模块文件粒度与 `unsafe` 物理隔离红线

1. **防上帝文件铁律**：全仓每个生产 `.rs` 文件目标 `<= 400` 行（硬上限 `700` 行，不含 `#[cfg(test)]`），发版门禁 `verify_release_gates.ps1` 强制卡住 `OVER_400_COUNT=0`。
2. **`unsafe` 物理隔离墙**：
   - 除以下 2 个受控文件外，全仓全部模块顶部强制 `#![forbid(unsafe_code)]`：
     1. `crates/deltaring-state/src/prefetch.rs`（`<= 150` 行）：封装 `x86_64` / `aarch64` CPU 缓存预取指令与安全回退；
     2. `crates/deltaring-wasm/src/ffi_guard.rs`（`<= 150` 行）：封装 `Arrow C Data Interface` 跨 Wasm 线性内存只读借用与 `memory.grow` 重入锁。
