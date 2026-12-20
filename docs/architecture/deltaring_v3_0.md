# DeltaRing 架构设计说明书
**—— 基于 Rust 的流批一体全增量同步与极致计算微内核引擎**

> [!NOTE]
> **Historical v3.0 Design RFC (Archived)** — 本文为项目早期架构蓝图原稿，现已归档保留作设计背景参考。现行单一事实源（SSOT）请以 [AGENTS.md](../../AGENTS.md)、[DIRECTORY_DESIGN.md](DIRECTORY_DESIGN.md)、[CONNECTOR_ARCHITECTURE.md](CONNECTOR_ARCHITECTURE.md) 与 [REQUIREMENTS_AND_ROADMAP.md](../REQUIREMENTS_AND_ROADMAP.md) 为准。
> 已演进/取代项摘要：取消 `< 25 MB` 边缘体积上限（切换为速度优先 `--profile release-max`）；永久禁用原稿提及的 `rdkafka` / `pg_replicate` / `mysql_cdc` / `vortex`（全原生纯 Safe Rust 实现）；接入层与连接器为纯同步零 `tokio`；移除多租户 `PG Wire` / `Arrow Flight SQL` 守护面（收敛为一作业一进程模型）；`FrameEnvelope` 与 `VNodePagedColumn` 已在 Phase-0 升级为零填充 `64B` 与页级 CoW `Read-Your-Writes`；CLI `eject` 实际签名为 `deltaring eject (--plan|--sql|--spec)`（无 Python SDK 或 `#[cartridge]` 宏）。

* **文档版本**：v3.0 Final（历史设计原稿 / 已归档）
* **系统定位**：单二进制、零序列化、代码为核心（Code-First）的新一代统一数据同步与高维有状态计算底座
* **工程策略**：85% 复用经过生产验证的顶级开源组件 + 约 1.3 万行纯安全（Safe Rust）核心自研闭环

---

## 一、 项目背景与核心设计目标

当前企业数据基础设施普遍面临严重的**“双栈割裂与资源税”**：
1. **同步与计算割裂**：数据集成工具（如 Flink CDC、SeaTunnel）长于异构连接但弱于复杂计算；列式分析引擎（如 DataFusion、Polars）长于批处理吞吐但缺乏流式持久化增量状态与细粒度容错。
2. **高昂的运行时与状态税**：基于 JVM + RocksDB 的传统流引擎在维护数百张分库分表同步或 TB 级双流宽表状态时，超过 60% 的 CPU 与内存消耗在跨语言 JNI 桥接、GC 停顿、逐行键值序列化（SerDe）以及 LSM-Tree 压缩写放大上。
3. **口径偏差与表达受限**：离线历史回刷与线上实时流往往维护两套代码，难以做到逐比特对齐；而在 AI 编程时代，过度依赖声明式配置（YAML）或纯 SQL 反而束缚了复杂业务逻辑、高频量化因子与自定义状态机的表达自由。

### 核心量化指标红线
* **极低资源底座**：单静态二进制体积小于 $25\text{ MB}$（边缘裁剪态），空载启动物理内存小于 $40\text{ MB}$；单台 4 核 8G 节点可稳定混流承载大于 $200$ 张业务表的全增量实时同步。
* **极致吞吐与低延迟**：实时流态端到端 P99 延迟低于 $2\text{ ms}$；高吞吐微批与高频滑窗计算单核吞吐达到同规格 JVM + RocksDB 方案的 $8$ 倍以上。
* **100% 逐比特流批对齐**：同一份算子拓扑横跨离线历史文件重放与线上实时 CDC 流，输出结果 $100\%$ 逐比特一致（Bit-Exact Determinism）。
* **生产高可用免疫**：上游业务库动态加列（DDL）、单行畸形脏数据注入、冷门空表闲置以及单任务热更新算子代码，均实现 **$0$ 秒全局停机**。

---

## 二、 第一性原理与跨领域设计基石

### 2.1 三条底层正交公理

1. **流批与同步的微积分同构公理（DBSP 增量微分代数）**
   在数学本质上，静态离线表是变更流对时间的积分，而实时 CDC 流是静态表对时间的微分：
   $$\text{Table}_t = \sum_{i \le t} \Delta_i, \qquad \Delta_t = \text{Table}_t - \text{Table}_{t-1}$$
   数据同步本质上是恒等或投影变换 $\Delta_{\text{out}} = \Pi(\Delta_{\text{in}})$，有状态流计算本质上是携带局部单步延迟寄存器（$z^{-1}$）的增量变换 $\Delta_{\text{out}} = f(\Delta_{\text{in}}, z^{-1}(\text{State}))$。全系统不设“流执行器”与“批执行器”两套分支，仅靠调节单帧行数即可平滑横跨流批。

2. **机械同情与零变形公理（Mechanical Sympathy）**
   现代 CPU 执行单条 AVX-512 / NEON 向量指令仅需约 $0.5\text{ ns}$，而一次跨核锁竞争、动态对象拆箱装箱或“列存转行存查键值库”的序列化损耗高达数千纳秒。本架构要求**网络接入帧、向量化算子计算、内存活跃热状态与持久化快照共享同构的列式内存布局**，将热路径序列化开销彻底清零。

3. **代码为核心与前端同构降级公理（Code-First & Ejectable）**
   声明式 YAML 配置、SQL 查询与 Python 构图脚本均是面向不同角色的意图语法糖，而图灵完备的强类型代码代表最终表达自由。所有前端入口单向透明降级为统一的物理算子拓扑图（Protobuf DAG），且任意 YAML 或 SQL 任务均支持通过一条命令无损弹出（`Eject`）为可读、无显式生命周期标注的 Rust SDK 代码，交由工程师或 AI 自由扩展。

### 2.2 跨领域工程原型借用

跳出传统大数据框架的局部改良，直接引入操作系统、数字音频、高频交易与 3A 游戏引擎中已被验证至物理极限的成熟范式：

| 传统大数据顽疾 | 跨领域参考原型 | 核心机制移植方案 | 架构收益 |
| :--- | :--- | :--- | :--- |
| **异构长尾连接器污染内核** | **UNIX Pipe / Arrow C ABI** | 核心源纯 Rust 原生直驱；冷门老旧数据源通过进程外共享内存零拷贝接入 | 隔离脏活累活，内核保持极致纯洁与内存安全 |
| **流批两套运行时，单行脏数据卡死整条管线** | **数字音频合成器 (`DSP Graph`) + `LMAX Disruptor`** | 绑核无等待 SPSC 环形缓冲；单旋钮动态伸缩批次规模；异常行通过位掩码分流至旁路死信母线（Aux DLQ Bus） | 一套无锁环网统合亚毫秒实时流与离线满载吞吐，脏数据零停顿剥离 |
| **秒级脚本热更与原生编译算力无法兼得** | **Linux 内核 `eBPF / XDP`** | 客户端预编译受检 `.wasm` 插件包，服务端 $5\text{ ms}$ 沙箱热挂载并共享列内存视图 | 摒弃慢速逐行脚本解释器，多租户共享进程热更新互不干扰 |
| **向量化计算与键值状态转换税、状态加字段迁移难** | **3A 游戏引擎 `ECS (SoA)`** | 高频数值状态按虚拟分片组织为连续类型列页（Struct-of-Arrays），状态加字段即挂载新列 | 算子直接在状态切片上跑原生 SIMD，TB 级历史状态结构升级零迁移 |

### 2.3 前沿学术论文算法“采纳 vs. 拒斥”边界

遵循“只引入能减少系统特例的轻量算法，坚决拒绝增加运维与代码复杂度的沉重机制”原则：

* **明确采纳的顶会成果**：
  1. **DBSP $\mathbb{Z}$-set 代数**（*PVLDB 2023*）：用正负整数权重（$+1$ 插入/更新后，$-1$ 删除/更新前）统一表达全增量同步与撤回修正，并在同一微批内自动正负抵消撤回风暴。
  2. **Netflix DBLog 无锁水位算法**：通过主键动态分块与事务日志高低水位标记（Low/High Watermark）内存对齐，实现零锁表全量到增量无缝切换。
  3. **FastLanes 1024 对齐与 ALP 无损浮点压缩**（*PVLDB 2023 / SIGMOD 2024*）：高吞吐批次按 $1024$ 的整数倍对齐，使普通安全标量代码 $100\%$ 触发编译器自动向量化；状态快照启用原生 ALP 浮点高比压缩。
  4. **ROF 松弛算子融合预取**（*PVLDB 2017*）：在状态键值映射层设置固定大小环形预取栅栏，分两阶段批量执行哈希计算与 CPU `__builtin_prefetch` 硬件预取，隐藏大状态随机访存的缓存未命中延迟。
  5. **Fugue 在线弹性迁移协议**（*PVLDB 2026*）：通过后台多轮迭代预拷贝脏状态页加内联轻量迁移屏障，实现亚毫秒级停顿的虚拟分片扩缩容。
* **明确拒斥的设计陷阱**：
  * **拒斥原生文件 `mmap` 或手写 `unsafe` 页表操纵**：规避操作系统同步缺页中断阻塞绑核线程及多核 `mprotect` 引发的跨核 TLB 击落（TLB Shootdown）延迟风暴。
  * **拒斥服务端内嵌 `rustc` 源码重编译**：规避每次微调逻辑等待数分钟编译及驻留数百 MB 编译内存的敏捷性灾难。
  * **拒斥传统逐行动态脚本（Lua / QuickJS / Rhai / PyUDF）**：规避列存拆箱为动态虚拟机对象引发的 $30 \sim 100$ 倍吞吐暴跌与 AI 小众语法幻觉。
  * **拒斥全局多维时钟协议（Timely Dataflow 复杂前沿追踪）**：主干保持极简的单维 `Epoch` 有向无环图，局部迭代收敛通过单算子内部 $z^{-1}$ 延迟缓冲解决。

---

## 三、 社区高质量组件复用与自研边界矩阵

严守“不重复造轮子”铁律，85% 外围与基础算子直接复用成熟的 Rust 工业级开源库，核心团队仅聚焦约 **13,000 行** 自研微内核闭环：

| 架构模块 | 策略 | 选定开源组件 | 选型依据与架构防腐边界 |
| :--- | :---: | :--- | :--- |
| **列式内存与组合键编码** | **100% 复用** | `arrow-rs`, `arrow-row`, `parquet`, `arrow-ffi` | 原生提供零拷贝 `StringViewArray`、1-bit `BooleanBuffer` 位图、多列定长键编码及原生 Parquet ALP 浮点编解码；跨插件边界统一走永久稳定的 `arrow-ffi` C ABI。 |
| **SQL 解析、优化与标量核** | **模块化摘取** | `datafusion-sql`, `datafusion-expr`, `datafusion-optimizer`, `datafusion-physical-expr` | **剥离其不支持持久流容错的拉取式 `ExecutionPlan` 调度器**，直接白嫖其 200+ 向量化内置函数、类型推导、列裁剪与谓词下推优化规则。 |
| **高阶矩阵与统计计算** | **100% 复用** | `faer`, `statrs` | 纯 Rust 极致性能线性代数库，通过 Arrow 连续内存切片零拷贝直连，支撑高频量化因子与信号分解。 |
| **绑核与无等待环网队列** | **100% 复用** | `core_affinity`, `rtrb` | `rtrb` 源自实时数字音频领域，提供严格无等待（Wait-Free）零分配 SPSC 环形队列，免除手写高危原子内存屏障。 |
| **状态哈希与混合缓存** | **100% 复用** | `hashbrown` (`RawTable`), `foyer` | `RawTable` 支持仅存哈希与行号索引；`foyer` 原生提供生产级内存加本地 NVMe Direct-IO 混合缓存池。 |
| **可插拔宽表与持久 LSM** | **双模插件** | 云端 `SlateDB` / 单机边缘 `fjall` | 云原生部署复用基于对象存储的无盘 LSM `SlateDB`；无对象存储的单机或边缘网关复用纯 Rust 嵌入式 LSM `fjall`，彻底摆脱 C++ RocksDB 依赖。 |
| **存储底座与通用数据库接口** | **100% 复用** | `object_store`, `arrow-adbc`, `vortex` | **全局唯一锁定 `object_store`**（严禁混用两套异步存储栈防连接池分裂）；关系库与分析库统一接入 `arrow-adbc` 零拷贝驱动；快照支持 `vortex` 极速随机点查格式。 |
| **CDC 解析与消息流** | **底座复用** | `pg_replicate`, `mysql_cdc`, `rdkafka` | 复用成熟的 WAL/Binlog 协议解析器，自研层仅实现上层 DBLog 无锁水位切换与对账状态机。 |
| **安全沙箱与物理内存硬限** | **100% 复用** | `wasmtime`, `tikv-jemallocator` | `wasmtime` 承载 $5\text{ ms}$ 自定义算子热加载；通过 `jemalloc` 线程 Arena 统计钩子实施物理 RSS 硬配额背压拦截，杜绝第三方库绕过配额引发 OOM。 |
| **流批微内核与分片列状态** | **100% 自研** | `deltaring-*` 核心 Crates | 聚焦社区空白：`DeltaBatch` 信封协议、绑核微批流调度器、按 `VNode` 错峰快照的分片列状态页、无锁 CDC 水位机与四本铁账对账器。 |

---

## 四、 系统总体架构设计（v3.0 实用主义微内核）

### 4.1 总体架构全景图

```text
  [YAML 同步配置]     [ANSI 流批 SQL]     [Python 构图 SDK]     [Rust 强类型 SDK (支持一键 Eject)]
         |                   |                    |                           |
         +-------------------+--------------------+---------------------------+
                                                  |
                                                  v
 [1. 客户端与控制面编译层] DataFusion Optimizer ---> Protobuf 物理拓扑图 + (可选) 预编译 .wasm 算子包
 ===================================================================================================
 [2. 统一异步接入层 (Tokio I/O Pool)] (空闲分区超 200ms 自动发射 WatermarkHeartbeat 租约帧)
     |-- 核心原生直驱: MySQL / PG (DBLog 无锁 CDC) | Kafka (rdkafka) | Parquet / Vortex / Iceberg
     |-- 通用标准插座: Arrow ADBC 零拷贝驱动 | 进程外 IPC Sidecar (隔离 Oracle / SQLServer 等长尾源)
     |-- 异步外呼通道: AsyncBatchOperator (大模型 Embedding / 在线维表微批限流调用 + L0 哈希缓存)
                                                  |
                                                  v  (经 rtrb Wait-Free SPSC 环队列零拷贝投递)
 [3. 绑核确定性计算环网 (Pinned Compute Cores: core_affinity, 纯同步无锁事件循环)]
     +---------------------------------------------------------------------------------------------+
     | DeltaBatch = FrameEnvelope(64B) + RecordBatch(StringView) + DLQ(1-bit) + ZWeights(Option) |
     +-------------------------------------+-------------------------------------------------------+
                                           |
              +----------------------------+----------------------------+
              v (正常有效行位掩码)                                       v (dlq_mask == 1 异常位掩码)
     [DataFusion PhysicalExpr 预编译向量核]                     [Aux DLQ 旁路死信母线 & 四本铁账核对]
              |
              v
     [faer 矩阵核 / Wasmtime 5ms 零拷贝热插件]
              |
              v
 [4. 双模可插拔状态与错峰快照层] (受 jemalloc 线程 Arena 物理内存水位硬配额管控)
     |-- 模态 A (定长高频数值/滑窗/向量): VNodePagedColumn<T> + hashbrown RawTable + ROF 两阶段预取
     |                                    (按 VNode 滚动错峰快照 + DeltaVec 缓冲，消除 CoW 拷贝毛刺)
     |-- 模态 B (变长一对多宽表 Join/大索引): StateStore Trait ---> 云端 [SlateDB + foyer] / 边缘 [fjall]
                                                  |
                                                  v  (Epoch 边界异步批量落盘 object_store)
                                  [S3 / 本地 NVMe 标准 Parquet(ALP) & Vortex 湖仓表]
```

### 4.2 核心数据载体：`DeltaBatch`（帧信封与按需向量分离）

彻底摒弃将表标识与批次纪元重复塞入每一行的冗余设计，严格遵循 Apache Arrow 同构物理规范，拆分为**固定帧头信封**与**按需挂载行向量**：

1. **固定帧头信封 `FrameEnvelope`（每批次仅 $64\text{ Bytes}$，对齐单个 CPU 缓存行）**：
   * 包含 `pipeline_id: u32`、`table_id: u32`、`vnode_id: u16`（固定划分 $2^{16} = 65,536$ 个虚拟分片桶）、`epoch_id: u64`、`watermark_ts: i64`、`schema_ver: u32` 以及 `FrameKind` 控制帧类型枚举（普通数据帧、空闲水位心跳帧、DDL 表结构演进屏障、Fugue 分片迁移切换屏障、Epoch 快照对齐标记）。
   * 整库同步 $200$ 张异构业务表时，不同表的批次通过各自独立的 `DeltaBatch` 信封共享同一条无锁环形队列按序混流调度，彻底消灭“一表一线程/一槽位”的资源浪费。
2. **零拷贝数据载荷 `payload: RecordBatch`**：
   * 所有字符串与二进制变长列强制采用 Arrow `StringViewArray` / `BinaryViewArray`（$12$ 字节内联前缀加缓冲区偏移），使同步清洗中的正则截取、子串过滤与跨算子传递实现零内存重分配。
   * 环网根据队列积压水位自动在 $64$ 行（亚毫秒低延迟流态）至 $16,384$ 行（$1024 \times 16$，满载自动向量化批态）之间平滑伸缩批次行数。
3. **按需死信隔离位图 `dlq_mask: Option<BooleanBuffer>`**：
   * 无脏数据时为 `None`（$0$ 字节开销）；当某批次内单行发生类型转换溢出、非法日期或畸形 JSON 解析错误时，算子不返回 `Err` 中断管线，仅分配每行 $1\text{ bit}$ 的位图标记异常行号并记录错误码字典，由环网出口自动旁路至死信表。
4. **按需微分权重列 `z_weights: Option<ScalarBuffer<i32>>`**：
   * 在占据企业 $85\%$ 流量的日志追加流与离线批处理场景下恒为 `None`（**$0$ 字节额外内存开销**）。
   * 仅当承载数据库 CDC `UPDATE / DELETE` 撤回流或双流修正关联时按需挂载 `i32` 权重数组（杜绝高频累加溢出）；算子入口处针对同一批次内相同主键的 $+1$ 与 $-1$ 记录自动执行代数抵消，直接过滤超七成瞬时撤回风暴。

### 4.3 控制与编译层：客户端预编译 + 服务端零重启热挂载

1. **95% 常规同步与计算（$0.2\text{ ms}$ 零编译启动）**：
   YAML 配置、SQL 与 Python/Rust 构图 SDK 在客户端经 `datafusion-optimizer` 完成列裁剪与谓词下推后，序列化为紧凑的 Protobuf 物理算子图发送至服务端 `deltaringd`。服务端直接组合进程内已按 `-O3` 预编译好的原生向量算子与 `datafusion-physical-expr` 表达式树，亚毫秒级创建管道实例运行。
2. **一键 `Eject` 与灰盒静态契约宏（`#[cartridge]`）**：
   当内置算子无法满足极端定制逻辑（如特殊行业报文拆解、路径依赖高频量化因子）时，执行 `deltaring eject sync.yaml -o custom_job.rs` 即可导出干净的 Rust SDK 代码。自定义算子通过 `#[cartridge(reads = [...], associative = true, deterministic = true)]` 静态声明读写列与代数结合律，使优化器面对自定义代码时仍能下推过滤条件并自动启用抗倾斜局部预聚合。
3. **5% 图灵完备自定义代码（$5\text{ ms}$ 安全沙箱热挂载）**：
   开发者或 AI 编写的自定义算子在客户端由本地工具链在 $1 \sim 2\text{ s}$ 内编译为轻量化 `.wasm` 组件上传；服务端 `deltaringd` 通过 `wasmtime` 在 **$5\text{ ms}$ 内完成实例化热挂载**，并借助 `arrow-ffi` 在线性内存边界零拷贝映射列缓冲，确保同进程内其余 $199$ 条在线业务流绝对安全、零重启抖动。针对独立部署的极致低延迟场景，保留单二进制静态链接编译模式。

### 4.4 调度与执行层：Tokio 异步接入池 + `rtrb` 绑核环网

1. **双层线程解耦**：外部网络 Socket、Kafka 消费与对象存储 I/O 运行在标准多线程 Tokio 运行时上；数据封装为 `DeltaBatch` 后，按 `vnode_id` 路由经 `rtrb` 无等待 SPSC 环形队列移交至 `core_affinity` 静态绑定的物理计算核。
2. **核内纯同步确定性轮询**：绑核计算线程内部不运行异步运行时、不存在 `.await` 挂起点取消撕裂隐患、无跨核锁竞争，且严禁算子读取物理系统墙钟（统一从 `FrameEnvelope.watermark_ts` 获取逻辑事件时间），从根源上保证历史 Parquet 回测与线上实时流的逐比特一致性。

### 4.5 状态与存储层：分片列页热态 + 可插拔云/边持久层

针对不同状态物理访问特征，采取双模分层架构：

1. **模态 A：定长高频数值/向量热状态（`VNodePagedColumn<T>`）**
   * **结构设计**：面向滑窗聚合、Welford 在线方差、量化因子与稠密特征向量。使用 `arrow-row` 将单列或多列组合键编码为字节切片，经 `hashbrown::RawTable` 映射为所属虚拟分片内的密集 32 位行号 `EntityId`（配合空闲位图 `FreeListBitmap` 原地回收 TTL 过期槽位，彻底消除墓碑内存空洞）。
   * **ROF 预取与原地 SIMD**：状态值按每个 `VNode` 独立维护在固定大小（如 $4096$ 元素/页）的连续对齐数组块中；查表时先通过 $64$ 元环形栅栏批量发射硬件预取指令，随后直接在连续切片上执行无分支自动向量化原地更新，序列化开销恒等于零；业务升级新增状态指标仅需追加新列容器，无需迁移历史状态。
2. **模态 B：变长一对多宽表关联与超内存大索引（`StateStore` 抽象）**
   * 面向电商订单主从表一对多 Join、长周期会话明细缓存与超大容量主键去重索引。
   * **云原生无状态部署**：挂载 `SlateDB + foyer`，本地 NVMe 充当纯高速缓存页池，持久化数据在 `Epoch` 边界异步批量写入 S3/MinIO 对象存储；节点故障时新容器无需拷贝数 TB 本地盘即可秒级拉起接管。
   * **单机与工业边缘部署**：挂载纯 Rust 嵌入式 LSM `fjall`，脱离对象存储依赖独立闭环运行。
   * **流湖一体快照**：状态快照直接输出为开启原生 ALP 浮点压缩的 Apache Parquet 或支持微秒级随机点查的 Vortex 列存文件，外部 DuckDB、StarRocks、Trino 可直接将其作为标准数据湖表零拷贝查询。

---

## 五、 核心模块划分与 Rust 接口契约规范

### 5.1 Cargo Workspace 模块结构与自研代码预算

```text
deltaring-engine/
├── crates/
│   ├── deltaring-core/       # (~2,000 行) FrameEnvelope、DeltaBatch、Z-Weight 抵消、无生命周期 SDK
│   ├── deltaring-ring/       # (~2,800 行) 绑核事件循环、rtrb 拓扑调度器、自适应攒批、空闲水位租约心跳
│   ├── deltaring-state/      # (~3,500 行) VNodePagedColumn、ROF 预取、错峰快照器、SlateDB/fjall 适配层
│   ├── deltaring-plan/       # (~2,500 行) DataFusion 表达式/优化器桥接、Protobuf 拓扑装载、Eject 生成器
│   ├── deltaring-wasm/       # (~1,000 行) Wasmtime 宿主沙箱、Arrow C Data Interface 零拷贝内存桥接
│   └── deltaring-connectors/        # (~1,800 行) DBLog 无锁高低水位状态机、ADBC 插座封装、四本铁账对账器
└── bins/
    ├── deltaringd/           # 服务端多租户零重启守护进程（内置 jemalloc 硬配额监控与 PG Wire 网关）
    └── deltaring-cli/        # 客户端编译、拓扑校验、一键 Eject 与热部署命令行工具
```

### 5.2 核心数据结构与 Trait 接口定义

```rust
use std::sync::Arc;
use arrow_array::RecordBatch;
use arrow_buffer::{BooleanBuffer, ScalarBuffer};

/// 控制帧与数据帧类型枚举
#[repr(u8)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum FrameKind {
    Data               = 0, // 常规列式数据微批
    WatermarkHeartbeat = 1, // 空闲源租约推进心跳（防止冷表锁死全局窗口水位）
    SchemaEvolution    = 2, // 内联上游 DDL 表结构动态演进屏障
    VNodeMigration     = 3, // Fugue 虚拟分片路由原子切换屏障
    EpochBarrier       = 4, // 错峰增量快照与四本铁账对账边界标记
}

/// 64 字节缓存行对齐的批次帧头信封（严格独立于行载荷，支持单环网百表异构混流）
#[repr(C, align(64))]
#[derive(Copy, Clone, Debug)]
pub struct FrameEnvelope {
    pub pipeline_id: u32,
    pub table_id: u32,
    pub epoch_id: u64,
    pub watermark_ts: i64,
    pub schema_ver: u32,
    pub vnode_id: u16,
    pub kind: FrameKind,
    pub _reserved: [u8; 25],
}

/// 引擎内部唯一流转的数据载体（纯追加与离线场景零额外字节开销）
#[derive(Clone)]
pub struct DeltaBatch {
    pub envelope: FrameEnvelope,
    pub payload: RecordBatch,                 // 变长列强制使用 StringViewArray / BinaryViewArray
    pub dlq_mask: Option<BooleanBuffer>,      // 按需分配的 1-bit 行级死信隔离位图
    pub z_weights: Option<ScalarBuffer<i32>>, // 按需分配的 DBSP 正负微分权重（None 代表全 +1 追加）
}

/// 灰盒算子静态契约：向优化器暴露代数性质，打破自定义代码黑盒
#[derive(Clone, Debug)]
pub struct CartridgeContract {
    pub name: &'static str,
    pub read_columns: &'static [&'static str],
    pub write_columns: &'static [&'static str],
    pub is_associative: bool,   // 为 true 时允许环网在检测到单 Key 倾斜时自动插入上游局部预聚合
    pub is_deterministic: bool, // 静态校验禁止物理时钟调用，确保历史回放与实时流逐比特一致
}

/// 按 VNode 隔离的定长连续列页容器（配合错峰快照与 Delta 暂存消除拷贝毛刺）
pub struct VNodePagedColumn<T: Copy + Default> {
    pages: Vec<Arc<[T; 4096]>>,
    delta_stash: Vec<(u32, T)>, // 当本 VNode 处于后台异步刷盘瞬间的微秒级并发写暂存区
    in_snapshot: bool,
}

impl<T: Copy + Default> VNodePagedColumn<T> {
    #[inline(always)]
    pub fn get(&self, entity_id: u32) -> T {
        let page_idx = (entity_id >> 12) as usize;
        let slot_idx = (entity_id & 4095) as usize;
        self.pages[page_idx][slot_idx]
    }

    #[inline(always)]
    pub fn write(&mut self, entity_id: u32, val: T) {
        if self.in_snapshot {
            self.delta_stash.push((entity_id, val));
            return;
        }
        let page_idx = (entity_id >> 12) as usize;
        let slot_idx = (entity_id & 4095) as usize;
        Arc::make_mut(&mut self.pages[page_idx])[slot_idx] = val;
    }
}

/// 面向变长宽表关联与超大索引的可插拔持久化状态接口（对接 SlateDB+foyer 或 fjall）
pub trait StateStore: Send + Sync + 'static {
    fn multi_get(&self, vnode: u16, keys: &[&[u8]], out: &mut Vec<Option< bytes::Bytes >>);
    fn write_batch(&self, vnode: u16, mutations: &[(&[u8], Option<&[u8]>)]);
    fn prefix_scan(&self, vnode: u16, prefix: &[u8]) -> Box<dyn Iterator<Item = (bytes::Bytes, bytes::Bytes)> + '_>;
    fn flush_epoch(&self, vnode_subset: &[u16], epoch_id: u64) -> Result<(), String>;
}
```

### 5.3 用户/AI 侧无生命周期句柄 SDK 编码示例（`Eject` 产物形态）

API 表面彻底消除 Rust 显式生命周期符号 `'a` 与异步复杂的 `Pin` 约束，使大模型一次生成编译通过率接近 $100\%$：

```rust
use deltaring_core::prelude::*;

#[cartridge(
    reads = ["symbol", "price", "volume"],
    writes = ["vwap_factor"],
    associative = false,
    deterministic = true
)]
pub fn compute_vwap_alpha(ctx: &mut EvalCtx, batch: DeltaBatch, state: &mut VNodeState) -> DeltaBatch {
    let symbols = batch.col_str_view("symbol");
    let prices  = batch.col_f64("price");   // 转型失败的脏行已在底层自动置位 dlq_mask，不中断批次
    let volumes = batch.col_f64("volume");

    // 第一阶段：批量解析组合键行号并自动触发 ROF 硬件缓存预取
    let eids = state.resolve_entities(&symbols);
    let mut sum_pv = state.paged_col_f64("sum_pv");
    let mut sum_v  = state.paged_col_f64("sum_v");

    // 第二阶段：纯标量安全代码自动向量化计算，自动感知 DBSP 正负撤回权重
    let vwap_col = ctx.map_rows_f64(&batch, |row, z_weight| {
        let eid = eids[row];
        let w = z_weight as f64;
        let new_pv = sum_pv.get(eid) + w * prices[row] * volumes[row];
        let new_v  = sum_v.get(eid)  + w * volumes[row];
        sum_pv.write(eid, new_pv);
        sum_v.write(eid, new_v);
        if new_v.abs() > f64::EPSILON { new_pv / new_v } else { 0.0 }
    });

    batch.with_column("vwap_factor", vwap_col)
}
```

---

## 六、 五大二阶工程隐患防御与生产保障协议

为确保系统在真实高负载下不发生尾部延迟雪崩或容器崩溃，内核固化以下六项刚性运行协议：

### 6.1 克服“生日悖论”的 `VNode` 滚动错峰快照协议
* **物理隐患**：在均匀哈希分布下，若全局在同一毫秒冻结数千个 `Arc<[T; 4096]>` 状态页，随后到达的第一个 $2048$ 行随机微批将按概率公式 $P = 1 - (1 - 1/M)^K$ 瞬间触发超过 $85\%$ 状态页的同步内存拷贝，造成内存瞬时翻倍与延迟尖峰。
* **防御协议**：严禁全核全部 `VNode` 在同一毫秒同时锁页。环网将 $65,536$ 个 `VNode` 划分为 $32$ 个错峰快照组，按组滚动克隆外层指针并开启极短期的 `delta_stash` 追加缓冲；后台线程在数毫秒内将该组脏页序列化写入 `foyer` 缓冲池后，立即释放 `Arc` 引用并将 `delta_stash` 合并回主列页，使快照期间的内存波动严格控制在 $3\%$ 以内。

### 6.2 `jemalloc` 线程 Arena 硬配额背压与 FFI 防腐墙
* **物理隐患**：复用的第三方组件（`wasmtime`、`SlateDB`、`rdkafka`）各自独立申请堆内存，纯逻辑计数器无法阻止突发大宽行撑爆容器触发 Linux OOM Killer。
* **防御协议**：全局挂载 `tikv-jemallocator` 并按管道组绑定独立内存 Arena。控制面每 $10\text{ ms}$ 无锁轮询真实物理驻留内存水位：一旦突破 $75\%$ 软水位即刻通知 `foyer` 加速刷盘淘汰冷页；突破 $88\%$ 硬水位立即冻结上游 Source 拉取令牌（Credit归零），实现绝对免 OOM 的确定性背压。

### 6.3 对象存储 Epoch 批量提交与冷 Key 异步挂起回填
* **物理隐患**：云原生 `SlateDB` 直写对象存储若按微批刷写 WAL 会产生高昂的 S3 `PUT` API 账单，而缓存未命中时同步等待 S3（$20 \sim 80\text{ ms}$）会饿死绑核计算线程。
* **防御协议**：`SlateDB` 仅在秒级 `Epoch` 检查点边界批量打包上传压缩 SST（两次检查点间依靠上游 Kafka / Binlog 确定性重放恢复，削减 $99\%$ 对象存储请求费）；宽表关联算子前置核内布隆过滤器拦截无效点查，对确需穿透读取远端 S3 的冷 Key 微批，挂起该帧上下文交由 Tokio I/O 池并发拉取，绑核计算线程无停顿继续处理其余 `VNode` 就绪帧。

### 6.4 空闲源租约心跳（Idle-Source Lease）与不停机 DDL 演进
* **防锁死心跳**：任何接入分区超过 $200\text{ ms}$ 无新业务事件到达时，Source 端口自动读取上游数据库当前逻辑位点时钟并发射空载 `WatermarkHeartbeat` 信封帧，杜绝冷门维表卡死下游全局滑动窗口与 `AS OF JOIN`。
* **无感 DDL 穿透**：捕获上游 `ALTER TABLE` 事件后，端口注入 `SchemaEvolution` 控制帧沿环网顺序推进；算子刷空前序批次后原地更新列名称到列下标的投影缓存，全程零重启。

### 6.5 内生“四本铁账”实时对账协议
利用 `EpochBarrier` 天然边界，端口与环网在底层零成本汇总记录条数与核心金额列（如订单实付金额，按 `z_weight` 带符号定点累加并跳过 `NULL`）校验和，每个检查点强制核验守恒恒等式：
$$\text{Count}_{\text{Source}}(e) + \text{Count}_{\text{Synthesized}}(e) = \text{Count}_{\text{SinkCommitted}}(e) + \text{Count}_{\text{Filtered}}(e) + \text{Count}_{\text{AuxDLQ}}(e)$$
其中 $\text{Count}_{\text{Synthesized}}(e)$ 如实记录 DBSP 有状态算子合法合成的新增行（如 `-1` 撤回放大行与 `WatermarkHeartbeat` 触发的窗口发射行；无状态管道恒为 `0`）。对账结果随检查点自动落入系统审计表；任何单行差异或脏数据剥离均支持按 `epoch_id` 与原始行偏移精确定位溯源。

### 6.6 Fugue 在线无停顿重分片与结合律自动解倾斜
* **在线扩缩容**：迁移热点或扩容分片 `VNode_k` 时，源核后台多轮异步预拷贝该分片的脏状态页至目标核；当剩余未同步增量缩减至单帧以内时，上游发射 `VNodeMigration` 屏障，目标核接管尾部增量并微秒级原子切换路由表。
* **自动局部预聚合**：环网内置轻量级高频键探针（Count-Min / Heavy-Hitter），一旦发现单 Key 占据核内流量超 $30\%$ 且目标算子契约声明 `is_associative = true`，自动在上游核插入微批局部预聚合层（Local Combiner），倾斜消退后自动旁路卸载。

---

## 七、 企业常见业务场景落地与预置标准库（StdLib）

### 7.1 五大高频生产场景通关矩阵

| 典型企业场景 | 核心业务痛点 | DeltaRing 落地方案与实效 |
| :--- | :--- | :--- |
| **1. 分库分表整库 CDC 入湖/入仓** | 百张表启动数十个 JVM 实例耗尽内存，上游加列或单条脏数据导致任务挂死 | 单进程连接池复用 Binlog 流 + `FrameEnvelope` 混流调度 + 1-bit 死信隔离 + 自动 DDL 同步，**节省超 $80\%$ 服务器成本** |
| **2. 电商交易多流大宽表打平** | 订单主表、明细表与退款流双流大状态序列化慢，主表微调引发乘数级撤回风暴 | 帧内 $\mathbb{Z}$-set 权重正负自动抵消 + `SlateDB / foyer` 变长多值关联 + 冷历史快照分层时间旅行点查 |
| **3. 互联网埋点清洗与漏斗归因** | 高吞吐嵌套 JSON 解析占满 CPU，弱网迟到补报导致会话窗口状态失控 | `StringView` 零拷贝按需路径提取 + 预置事件时间会话窗口算子 + 空闲源心跳平滑推进水位 |
| **4. 量化高频因子与 180 天口径重刷** | Python 回测与 Flink 实时信号对不上；业务改统计口径需另写 Spark 离线脚本导表对齐 | 同一份算子拓扑挂载历史 Parquet 满载回刷后无缝切回实时流，结合 `faer` 矩阵核实现**逐比特对齐** |
| **5. 企业增量 RAG 与毫秒级动态风控** | 定时全量跑脚本重复消耗大模型 API 额度；风控运营凌晨紧急改规则发版慢 | 微分语义仅挑出变更段落触发 `AsyncBatchOperator` 限流调 Embedding；风控新算子经客户端编译 `.wasm` **$5\text{ ms}$ 热上线** |

### 7.2 二八体验分层与生态“零侵略伪装”
* **出厂预置 20 个工业级标准算子积木（StdLib）**：内置整库正则路由、DBLog 全增量合并、主键幂等去重（`Deduplicate`）、SCD Type-2 历史拉链表、向量化 `AS OF JOIN`、滑动/滚动/会话窗口、JSON 向量化拍平脱敏、Welford 在线矩估计与异常分位数检测。确保 **$85\%$ 的日常同步与宽表需求仅用 15 行 YAML 或标准 SQL 零代码上线**。
* **控制面协议伪装**：`deltaringd` 原生实现 **PostgreSQL Wire Protocol** 与 **Arrow Flight SQL**。企业现有的 Airflow、DolphinScheduler、DBT、Grafana 与 Prometheus 无需安装任何私有插件，可直接将本引擎视作标准 PostgreSQL 节点下发 `CREATE PIPELINE`、查询实时运行指标与对账铁账表。

---

## 八、 渐进式楔子演进路线图与验收里程碑

摒弃“一上来全面替换企业存量计算集群”的高风险路线，采取从同步边缘痛点切入、逐步向核心有状态计算纵深推进的三阶段楔子战略：

### 阶段一：高密度无锁同步与脏数据免疫 MVP（M1 — M4）
* **研发重点**：完成 `DeltaBatch` 信封协议、`rtrb` 绑核环网、MySQL/PG DBLog 无锁全增量 CDC、Kafka 与 Parquet/Iceberg/StarRocks 写出端口、1-bit 旁路死信队列、四本铁账对账器以及前 10 个同步清洗预置积木（打通 YAML/SQL 一键 `Eject`）。
* **验收标准**：单台 4 核 8G 节点稳定实时同步大于 $200$ 张分库分表；注入畸形脏数据与执行上游在线加列实现 $0$ 秒中断；端到端对账准确率 $100\%$。

### 阶段二：双模列式状态、5ms 沙箱热更与流批逐比特对齐（M5 — M9）
* **研发重点**：上线 `VNodePagedColumn<T>` 错峰快照状态页、ROF 预取、`SlateDB + foyer` / `fjall` 可插拔宽表存储、`wasmtime` Arrow-FFI 零拷贝热挂载、确定性历史重放时钟、向量化 `AS OF JOIN`、`AsyncBatchOperator` AI 特征外呼通道，以及小于 $25\text{ MB}$ 的工业边缘静态编译模式。
* **验收标准**：百万活跃 Key 滑窗与量化因子压测吞吐达到同规格 Flink + RocksDB 的 $8$ 倍以上，实时流 P99 延迟小于 $2\text{ ms}$；180 天历史文件回放与实时流输出结果 $100\%$ 逐比特一致。

### 阶段三：分布式 Fugue 弹性集群与 AI 自愈生态（M10 — M14）
* **研发重点**：打通基于 Arrow Flight 的跨节点高速分区 Shuffle、Fugue $65,536$ 虚拟分片在线热迁移协议、Heavy-Hitter 自动局部预聚合解倾斜，以及导出算子级 CPU 周期、缓存命中率与倾斜度的 AI Agent 硬件自省调优接口。
* **验收标准**：TB 级大状态流作业在线扩缩容期间 P99 尾延迟波动小于 $50\text{ ms}$，支持百节点级线性水平扩展。