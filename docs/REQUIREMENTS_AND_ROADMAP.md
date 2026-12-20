# DeltaRing — 结构化需求规格与“核心优先”总体研发计划（Master Plan）

> **目录与依赖 DAG**：[docs/architecture/DIRECTORY_DESIGN.md](architecture/DIRECTORY_DESIGN.md) · **异构连接器架构**：[docs/architecture/CONNECTOR_ARCHITECTURE.md](architecture/CONNECTOR_ARCHITECTURE.md) · **历史设计原稿（已归档）**：[docs/architecture/deltaring_v3_0.md](architecture/deltaring_v3_0.md)
> **Phase-0 实测验证摘要（已全部通过，复现：`cargo bench -p deltaring-ring --bench phase0_gates`）**：
> - `Gate 0.1–0.2`：`FrameEnvelope` 精确 `64B` 零尾部填充，`StringView` 过滤零堆重分配；全列 $\mathbb{Z}$-set 撤回抵消率 `99.99%`；流态 `batch=64` 与批态 `batch=16,384` 输出逐比特一致且五项守恒账本零误差。
> - `Gate 0.3–0.4`：`VNodePagedColumn<T>` 改为页级 CoW 保障 `Read-Your-Writes`（并发随机写页拷贝 `2.73% < 3%`），跨线程 `rtrb` SPSC 环网微秒级延迟远低于 `< 2 ms` 红线；百万活跃 Key SoA + `ROF` 预取单核吞吐达数百万行/秒。
> **排期总原则（Core-First, Plumbing-Last）**：按技术壁垒密度与不可替代性严格排序（`P0 -> P7`），先把微内核的计算表达、有状态算子、无锁水位状态机与持久恢复做到极致且 100% 离线确定性可测，最后再挂外围协议、全栈异构连接器生态与线速性能演进。

---

## 一、 已锁定架构与工程决策（User-Locked Decisions）

1. **`A1` · 分阶段并行构建与独立红队复审**：
   - 按大阶段（`P1 -> P4` 及后续工程演进波次）分批推进；
   - 每个微任务（`T_i.j`）均经过 **「设计方案审查 → 模块编码与双模确定性单测 → 独立架构与账本审计」** 严格核验；
   - 发现架构或语义分叉立即暂停并向用户确认，阶段验收通过后再进入下一波次。
2. **`A2` · 单一列存底座对齐与速度优先统一构建**：
   - 全 Workspace 统一锁死 **`arrow-* / parquet = 60.2`**，与 **`datafusion-* = 56.0.0`** 及 **`slatedb = 0.18.1`** 共享唯一 `arrow ^60.2` 和 `object_store ^0.14.2`（`cargo tree -d` 零分裂）。
   - 取消早期 `< 25 MiB` `release-edge` 体积上限，全面切换为速度优先的 **`[profile.release-max]`**（`opt-level = 3`、`lto = "thin"`、`codegen-units = 1`、`panic = "abort"`、`strip = "symbols"`）；`deltaringd` 与 `deltaring-cli` 默认启用完整生产特性（含 Linux `tikv-jemallocator`），同时保持核心底座与非 SQL 运行态（`deltaringd --no-default-features --features wasm-jit,callout`）零 `tokio`、零 `datafusion-*`。
3. **`A3` · `P2` 首条真实库 CDC 源锁定（禁空壳 Crate）**：
   - **`T2.1`（DBLog 无锁高低水位全增量状态机）+ `T2.4`（PostgreSQL 逻辑复制 WAL + `pgoutput` v1/v2 纯 Safe Rust 解码 $\to$ Parquet(ALP) 入湖链路）**为 `P2` 唯一优先对接的真实库 CDC 源。
   - **永久禁止**引入 crates.io 上的占位空壳依赖 `pg_replicate = "0.1"`；PostgreSQL 逻辑复制协议帧与 `pgoutput` 二进制解码全部在 `crates/deltaring-connectors/src/postgres/` 中以纯 Safe Rust 实现。
4. **`A4` · 依赖边界、原生 TLS/HTTPS 与官方 MongoDB 驱动隔离决策**：
   - **永久禁止**破坏单一列存底座或引入重型 C/C++/汇编工具链的外部依赖：`iceberg`（列存分裂 + `opendal` 冲突）、`rdkafka` / `rdkafka-sys`（C++ FFI）、`aws-lc-rs` / `aws-lc-sys` / `openssl-sys`（C/汇编 TLS 工具链）以及已裁剪的 `tonic` / `arrow-flight` / `pgwire`。
   - **原生加密传输与高性能基础库**：全连接器与外呼统一基于 **`rustls 0.23`（纯 `ring` 后端）** + 共享 Keep-Alive 连接池同步 HTTP/HTTPS（**`ureq 3.6`**，禁用隐式 `gzip` 防止破坏原始 `.gz` 对象）+ 硬件加速密码学与校验（`sha2`、`sha1`、`md-5`、`hmac`、`pbkdf2`、`rsa`、`subtle`、`crc32c`、`crc32fast`）+ 严格 YAML 1.2 解析（`yaml-rust2 0.13`）。
   - **官方 MongoDB 驱动严格进程外隔离**：`mongodb = "=3.6.0"`（`rustls-tls`、`dns-resolver`、`bson-3`、`compat-3-3-0`）+ `bson 3.1` 仅允许存在于独立二进制 `bins/deltaring-mongo-sidecar`，主程序 `deltaringd`、`deltaring-cli` 与全部核心 crate 严禁拉入 `mongodb`。

---

## 二、 核心量化红线（SLA / SLO）

- **高效低耗底座**：单作业进程空载物理 RSS `< 40 MB`，`4C8G` 单机混流承载 `> 200` 张表；统一采用 `--profile release-max` 与 Linux 默认 `jemalloc` 榨干吞吐；同步层与非 SQL 运行态严守零 `tokio`、零 `mongodb`。
- **极致吞吐与低延迟**：实时流态环网端到端 `P99 < 2 ms`（基线实测 `P50 = 4.10 µs`, `P99 = 4.70–5.30 µs`）；百万活跃 Key 有状态计算单核吞吐达数百万行/秒（`5.73 M rows/s` 中位数）；连接器直通、列式解码、Keep-Alive HTTP 与硬件加速 HMAC/CRC 持续追求极致速度。
- **流批 100% 逐比特确定性**：同一算子拓扑在 `batch=64` 与 `batch=16,384` 下输出字节哈希（`0x9486fd006a4258e9`）与内部状态位模式 `100%` 一致。
- **五项行数守恒账本**：每个 `EpochBarrier` 强制核验 `Source + Synthesized == SinkCommitted + Filtered + AuxDLQ`、算子级局部守恒及核心数值列带权（`z_weight * scaled_value`，跳过 `NULL`）定点校验和。
- **生产零停机免疫**：在线 `ALTER TABLE` 加列、单行脏数据 `1-bit DLQ` 旁路、冷表水位心跳、单算子 `.wasm` 热更均实现 `0` 秒全局停机。

---

## 三、 细化微任务工作分解清单（14-Task WBS：`P1 -> P4`）

### 阶段 `P1`：编译拓扑大脑、8 大核心有状态算子与一键 `Eject`（5 个微任务）

| 任务 ID | 归属模块 | 核心交付与架构映射 | 审查焦点 | 硬验收标准 |
| :---: | :--- | :--- | :--- | :--- |
| **`T1.1`** | `Cargo.toml`<br/>`deltaring-plan::proto`<br/>`deltaring-plan::assembler` | 升级 Workspace 至 `Arrow/Parquet 60.2` + `prost 0.14`；实现与 [deltaring_plan.proto](../proto/deltaring_plan.proto) 1:1 对齐的 Protobuf 拓扑编解码及 `< 0.2 ms` 物理算子图装配器 | 校验 `arrow 60.2` 升级零破坏 P0 测试；确保 `cargo tree -d` 核心列存零分裂；核对 Protobuf 字段完整覆盖 8 大标准算子配置 | `cargo tree -d` 零重复；拓扑编解码与装配 `< 0.2 ms`；P0 全部测试全绿 |
| **`T1.2`** | `deltaring-plan::expr`<br/>`deltaring-plan::sql_compiler` | 接入 `datafusion-physical-expr 56.0`（运行态）与 feature-gated `sql-compiler`（`datafusion-sql` + `datafusion-optimizer`）；构建 `DlqSafeExpr` 表达式求值核 | 拦截除零/溢出/非法转型导致整批 `Err` 中断的问题，统一转为 `1-bit dlq_mask`；严禁引入 DataFusion 拉取式 `ExecutionPlan` 调度器 | SQL `SELECT/WHERE` 经列裁剪与谓词下推编译为 `PipelineTopology`；注入脏行零中断且五项账本守恒 |
| **`T1.3`** | `deltaring-plan::stdlib_sync` | 实现增量同步 4 基石：`VectorProjectFilter`、`PkDeduplicateUpsert`、`StringViewJsonExtract`、`ScdType2Tracker` 并注册至装配器 | 去重/SCD2 更新必须发出精确配对 `-1/+1` 撤回；JSON 提取禁反序列化整棵 DOM，基于 `StringView` 原位切片并将畸形 JSON 旁路至 `Aux DLQ` | 4 算子全部通过 `batch=64` vs `batch=16,384` 逐比特对齐与账本守恒测试 |
| **`T1.4`** | `deltaring-plan::stdlib_quant` | 实现流批量化 4 王牌：`CausalAsOfJoin`、`EventTimeWindowAgg`、`OnlineMomentsFaer`（Welford + `faer 0.24` 岭回归）、`MultiTableRegexRouter` | **防未来函数审查**：`AS OF JOIN` 严守 `t_right <= t_left`；窗口 100% 依赖 `watermark_ts` 禁读墙钟；`faer` 奇异矩阵岭正则防 `NaN` | 构造未来时间戳诱饵测试验证零泄露；4 算子流态 `64` 与批态 `16,384` 100% 逐比特一致 |
| **`T1.5`** | `deltaring-plan::eject`<br/>`bins/deltaring-cli` | 实现一键无损弹出 `eject_rust_cartridge` 及 `deltaring-cli`（`compile` / `inspect` / `eject`）完整链路 | 审查生成源码是否彻底消除显式 `'a` 生命周期、`Pin` 与私有类型泄漏；核验全仓文件粒度与依赖守卫 | 导出 `.rs` 源码自动编译一次通过且输出与解释执行逐比特一致；`release-max` 构建自检全绿 |

---

### 阶段 `P2`：DBLog 无锁水位状态机、双模持久状态与恢复链路（4 个微任务）

- **`T2.1` · 纯算法层 Netflix DBLog 无锁高低水位状态机（`deltaring-connector::dblog`）**：
  - 零 I/O、零 `.await`、纯同步算法状态机，拆分为 `chunk_planner`、`types`、`routing`、`reconcile` 与 `watermark_machine`。
  - 通过混沌交错确定性单测证明：全量块与增量流任意交错下零丢行、零重复计数且五项账本严格守恒。
- **`T2.2` · Mode-B 持久宽表状态与一对多 `StreamJoin`（`deltaring-state` + `deltaring-plan::stdlib_sync::stream_join`）**：
  - `PrefixBloomFilter`、`EpochOverlayStore<B: KvBackend>`、`FjallStateStore`（默认 `mode-b-fjall`）、`SlateDbStateStore`（可选 `cloud-slatedb`）与一对多对称 `StreamJoinCartridge`。
- **`T2.3` · 无损快照恢复、`EpochBarrier` 检查点清单与强杀重启 100% 逐比特恢复**：
  - `frame_flags::BROADCAST_VNODE`、`snapshot_restore` 无损列存恢复与 `CheckpointManifest` 32 组错峰追赶恢复。
- **`T2.4` · PostgreSQL WAL 逻辑复制 $\to$ Parquet(ALP) 入湖管道 + 内存硬背压 + Linux 默认 `jemalloc`**：
  - 纯 Safe Rust PG 逻辑复制协议（`SSLRequest` TLS + `pgoutput` v1/v2）与单槽 `> 200` 表复用器；`alp_export` 浮点压缩导出；`75% / 88%` 物理内存水位背压；`bins/deltaringd` 与 `bins/deltaring-cli` 在 Linux 默认启用 `tikv-jemallocator = 0.7`（非 Linux 安全回退）。

---

### 阶段 `P3`：`5ms` Wasm 零拷贝热挂载沙箱与限流微批外呼（2 个微任务）

- **`T3.1` · `deltaring-wasm` 宿主沙箱、受控 Arrow C ABI 零拷贝桥与热挂载链路**：
  - `ffi_guard.rs`（`<= 150` 行）作为全仓第 2 个 `unsafe` 物理隔离模块，其余模块一律 `#![forbid(unsafe_code)]`。
  - 基于 `arrow-* 60.2`（`ffi`）与 `wasmtime = 34.0.2`，热替换 `< 5 ms`，Trap/超燃料自动旁路 `1-bit dlq_mask`；`deltaring validate-wasm` 支持离线校验。
- **`T3.2` · `deltaring-gateway::async_batch` 微批外呼、L0 确定性录制缓存与会话预算硬封顶**：
  - 纯同步内核模块（默认零 `tokio`、零 `.await`、零系统墙钟）：`cache.rs`（L0 确定性缓存）、`budget.rs`（并发与会话调用额度封顶）与 `replay_cartridge.rs`（离线重放卡带）；配合同步连接池 `http_callout.rs` 支撑生产 HTTPS 微批外呼与 `shadow-diff` 零扣费回放。

---

### 阶段 `P4`：单作业运行模型、异构连接器与生产交付套件（3 个微任务 + 演进裁剪）

- **`T4.1` · 单作业运行面收敛与协议栈减法**：
  - 全面落地「一作业 = 一进程」单作业运行模型（`deltaring run <job.yaml|job.pb>`、`deltaringd run <job.yaml|job.pb>`），通过原子 `status.json`、同步 `/metrics`、HTTPS Webhook 与 `deltaring doctor` 暴露观测能力。
  - **已彻底裁剪死代码**：移除空载多租户服务端 `deltaring-gateway::pgwire_srv` 与 `deltaring-gateway::flight_mesh`，删除 `tonic` 与 `arrow-flight` 依赖，保留 `deltaring-gateway` 专注 `async_batch` 微批外呼与 L0 录播缓存。
- **`T4.2` · 异构连接器、统一 TLS/HTTPS 与官方 MongoDB Sidecar**：
  - 统一 `TlsConfigSpec` 与共享 `ureq` Keep-Alive 池覆盖 PG、MySQL、Kafka、S3、Iceberg REST、ClickHouse、StarRocks/Doris、HTTP Callout 与 Webhook；
  - `deltaring-connector::bridges::{ipc_sidecar, adbc_bridge}` 支撑 Oracle/MSSQL 与独立 `bins/deltaring-mongo-sidecar`（官方 `mongodb = "=3.6.0"` + `bson 3.1` + `--doctor` 探针）；
  - `deltaring-connectors::kafka`（纯 Rust 线协议 + TLS + SASL）、`lakehouse`（并发多分区 S3 上传 + Iceberg v2 CAS + `C4` 合并器）与 `clickhouse`（合并 `ArrowStream` POST）。
- **`T4.3` · 倾斜预聚合、Fugue 迁移屏障与生产交付模板**：
  - `deltaring-ring::skew_combiner` 与 `FrameKind::VNodeMigration` 路由迁移屏障（`deltaring-ring::executor` / `executor_catchup`，单测 `tests/fugue_and_skew_determinism.rs`）保持纯同步确定性内核实现；
  - 交付多阶段 `Dockerfile`（`--profile release-max`、可选 `TARGET_CPU`、非 root 用户与 CA 证书）、`deploy/systemd/deltaring@.service` 与 6 套经 `examples_yaml_validate` 自动校验的 `examples/jobs/*.yaml` 生产模板及 2 套 `examples/quickstart/` 3 分钟本地 Demo。

---

### 阶段 `P5`：分阶段性能实测、按表并行处理链、检查点镜像自愈与确定性仿真（S0 → S3）

- **`S0`（`T5.0`–`T5.1`）· 7 段耗时计时、三场景台账与全连接器 `Send` 审计**：
  - L2 `deltaring-connector::runner::stage_timing` 按表记录 7 段微秒耗时并暴露至 `status.json` 与 `/metrics`（`deltaring-ring` 维持零墙钟约束）；
  - 全量连接器（`ManagedTableSink: Send`、`BatchTransformStage: Send`）核验通过，实测台账登记至 [docs/S0_PROFILING_LEDGER.md](S0_PROFILING_LEDGER.md)。
- **`S1`（`T5.2`–`T5.3`）· 按表并行处理链与单大表分区并行编码**：
  - `MultiTableVoqDriver` 按表将计算/下降/指纹/下游编码准备放入固定工作线程池（`std::thread::scope`，零 `tokio`，按上一轮耗时降序调度），下游提交、`sync_manifest.json` 保存与游标确认维持原序串行；
  - Iceberg/文件 Sink 将不可变 Parquet/Avro 编码与上传前移至 `prepare_epoch`，单大表支持按分区/分块并行编码。
- **`S2`（`T5.4`–`T5.7`）· `CheckpointFs` 抽象、镜像双写与读时自动修复**：
  - `deltaring-state` 提供 `CheckpointFs`（`LocalCheckpointFs`、`MirroredCheckpointFs`），`deltaring-connectors::lakehouse` 注入对象存储镜像实现；
  - 主副本与镜像并行写入；主副本校验失败或本地盘清空时自动从镜像拉回校验并修复，两份均损坏则隔离该表拒绝带错运行。
- **`S3`（`T5.8`–`T5.11`）· 零外部依赖确定性仿真测试（DST）**：
  - 在 `crates/deltaring-connectors/tests/dst/` 下构建确定性伪随机数（`SimRng`）、虚拟对象存储（`SimObjectBackend`）、可注错虚拟文件系统（`SimMirroredDiskPair`）、可回退多表 CDC 流（`SimCdcSource`）及带提交前后掉包/断连注入的事务汇聚层（`SimFaultSink`）；
  - 通过单 `u64` 种子（`DELTARING_DST_SEED` / `DELTARING_DST_SEEDS`）驱动乱序并发准备、2PC/AtomicCas 掉应答、镜盘断连与主盘损坏崩溃重启，并与无故障串行基线逐行比对；
  - 32 种子默认集与 200 种子压测集（三类混沌场景共 600 组仿真，`--release` 耗时 `92.23s`）全部 `4/4` 通过，行级结果、五项账本与隔离表状态 `100%` 一致。

---

### 阶段 `P6`（`v0.3.0`）：线速二进制快照/CDC、有界内存流式湖仓与 8 路多表回填

- **PostgreSQL 线速快照与缓冲 WAL 流**：使用 `pg_stats` 直方图区间切分 + 流式 `COPY (FORMAT BINARY / TEXT)` 替代逐行查询；按表列 OID 白名单安全启用 `pgoutput` 二进制解码；引入双线程有界队列 `BufferedCdcStream` 解耦网络读与下游写入。
- **MySQL 8.0 `O(1)` 范围分片与直写 Arrow Binlog**：切换至 `O(1)` 主键范围探测与阻塞式带心跳长连接，Binlog Row v2 二进制直接解码至列式 Arrow 数组（免中间文本转换）；3 容器独立实测 `1M + 50k` 达 `903,805 rows/s`、`110.1 ms` 追平、`14.3 MiB` RSS。
- **ClickHouse 4 路并行 `ArrowStream` 与 Iceberg v2 流式写入 / 有界合并**：ClickHouse `prepare_epoch` 预编码可复用缓冲 + 4 路并行分块 POST；Iceberg v2 全面切换至 4 路并行流式 Parquet 写入器与有界内存 `deltaring compact`（单表 1,000 万行峰值内存由 `1,724 MiB` 降至 `330.8 MiB`，合并耗时 `5.31 s`）。
- **8 路多表并行回填与合批快照提交**：Runner 引入 8 路多表并发回填与批量并行快照提交，8 核云机 32 表 PG 1,000 万行快照吞吐达 `1,503,146 rows/s`（ClickHouse，对比 Debezium+Kafka 快 `28.1x`、省 `16.7x` 峰值内存）与 `1,421,607 rows/s`（Iceberg v2），并补充 `dst/v03_wire_speed_dst.rs` 确定性仿真覆盖。

---

### 阶段 `P7`（`v0.4.0` 生态扩展：Phase 1 减债 + Wave A / B / C 全栈纯 Rust 连接器）

> **零新增第三方 Crate 红线**：全 3 个波次复用现有 `rustls`（`ring`）、`ureq 3.6`、`rsa 0.9`（启用 `sha2` 特性实现 RS256 JWT）与单一 `Arrow/Parquet 60.2`，保持 0 `tokio`（同步层）、0 `gRPC`/`tonic`、0 `apache-avro`、`OVER_400_COUNT=0`。

- **Phase 1（统一底座与技术债收敛）**：退役旧版局部专用 `LocalIcebergV2*` 与零生产调用 `LakehouseTableSink`/`SinkCommitReceipt`，全本地与 S3 Iceberg 统一归口 `SyncIcebergV2*` + `SyncObjectBackend`；提取 `deltaring-core::fmt_util`；补充标准化 `mysql-to-clickhouse` 与 `pg-to-iceberg-s3` 基准跑道。
- **Wave A（云存储、REST Catalog 与云数据库加固，`wave_a_*` 4 套测试）**：
  - 统一 `S3EndpointSpec`（`addressing_style`、`auth_mode` IAM/IRSA/ECS/IMDSv2/Profile、`cas_header_mode`），全面覆盖 AWS S3 / 阿里云 OSS / 腾讯云 COS / Cloudflare R2 / MinIO / SeaweedFS；
  - `iceberg_rest` 新增 OAuth2 自动刷新、AWS SigV4 REST 签名（Glue / S3 Tables）与 `vended_credentials`（Polaris / Lakekeeper / Nessie / Unity）及实时 `doctor`；
  - `files` 升级流式 `ArrowWriter` 与 Hive `col=val` 分区 Parquet/JSONL/CSV 读写；
  - PG/MySQL 云衍生库兼容与 `doctor` 加固（RDS / PolarDB / Supabase / Neon / openGauss、MariaDB 10–11 GTID / TiDB / OceanBase / PolarDB MySQL）。
- **Wave B（搜索、缓存与流式消息生态，`wave_b_*` 4 套测试）**：
  - 原生 `elasticsearch`/`opensearch`（并发 `_bulk` NDJSON + `429` 重试 + PIT/`search_after` 源）；
  - 纯 Rust 同步流水线 `redis`/Valkey（RESP2/3 + Cluster CRC16 + `SCAN`/`XREAD` CDC）；
  - `kafka` 原生 Schema Registry（Confluent/Redpanda/Karapace 5 字节线头 + 纯 Rust Avro/Protobuf/JSON Schema）；
  - 纯 Rust 同步 `nats` JetStream Pull 源与 `Nats-Msg-Id` 去重写入。
- **Wave C（零 gRPC 云数仓与通用 HTTP 批量目标，`wave_c_*` 3 套测试）**：
  - 共享 `auth_jwt.rs`（RS256 JWT）；原生 `bigquery`（Parquet/NDJSON Load Job + 暂存表 `MERGE INTO` + `tabledata.list`/分页查询源）；
  - 原生 `snowflake`（SQL REST API v2 + `direct_sql` / `external_s3_stage` Parquet `COPY INTO`）；
  - 通用 `http` REST/Webhook 并发批量写入（`json_array`/`ndjson`/`cdc_json` + HMAC-SHA256 + `Idempotency-Key`）；配套 12 套生产 `examples/jobs/*.yaml` 模板与 100% 对齐的 `.env.example`。
