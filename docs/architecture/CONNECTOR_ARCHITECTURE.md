# DeltaRing — 异构连接器分层架构设计（N × M 双向同步）

> **定位**：定义支持关系型库（PostgreSQL / MySQL / SQL Server / Oracle / DB2 等）、文档库（MongoDB）、数据湖（Iceberg / Delta）与分析型库（StarRocks / Doris / ClickHouse / Greenplum）双向离线与实时 CDC 同步的统一连接器架构。
> **核心超越点**：吸收 Flink FLIP-27 动态游标分片与两阶段提交精华，同时通过 **Arrow 列存零拷贝快路径、交换机 VOQ 表级虚拟队列异步 DDL 隔离、1-bit 旁路死信、VNode 加性同态内容指纹**，根治传统 JVM 同步工具“吃内存、拆封包慢、一表改表全库卡停、毒丸炸流、跑完不敢信数据对不对”五大顽疾。
> **关联文档**：[DIRECTORY_DESIGN.md](DIRECTORY_DESIGN.md) · [deltaring_v3_0.md](deltaring_v3_0.md) · [REQUIREMENTS_AND_ROADMAP.md](../REQUIREMENTS_AND_ROADMAP.md)

---

## 一、 设计目标与边界原则

1. **微内核零侵入**：`deltaring-core`（L0）、`deltaring-state`（L1）、`deltaring-ring`（L1）、`deltaring-plan`（L2）、`deltaring-wasm`（L2）保持不变；绑核计算线程不引入异步运行时，也不直接执行阻塞网络或磁盘读写。
2. **N + M 解耦**：源与目标严禁直接感知彼此方言。所有源只翻译到引擎标准模型（`N` 份），所有目标只从引擎标准模型翻译出去（`M` 份）。
3. **底层引擎与具体插件一刀切开**：
   - **底层连接器引擎（全局唯一 1 份）**：负责懒加载分片发牌、VOQ 表级隔离队列、只读快照与 CDC 对齐、大事务溢写、按目标能力分层下降写出、表结构演进规划、同态指纹对账、限速反压与两阶段检查点恢复。
   - **各 Source / Sink 实现（薄插件）**：只负责本系统的连接协议、方言类型转换、游标式下一分片切分、单分片读取、单连接变更解码、真实表结构查询与物理落库；**严禁插件私自起线程池、私自写本地断点文件或私自算增删抵消**。
4. **双轨接入隔离重依赖**：
   - 高频且协议清晰的系统（PG / MySQL / Iceberg / StarRocks / Doris / Kafka）用纯 Safe Rust 原生插件按 Cargo Feature 编译；
   - 协议封闭或带重型 C/JDBC 驱动的传统库（Oracle / DB2 / SQL Server 等）走引擎内置的 **ADBC + SQL 方言模板** 或 **Arrow IPC 独立 Sidecar 进程**，确保主程序 `< 25 MB` 且 `#![forbid(unsafe_code)]`。

---

## 二、 模块切分与快慢双路数据流

将原混杂包拆分为 3 个职责单一的 L2 Crate，插件模块之间禁止横向互相引用：

```text
crates/
├── deltaring-connector/      # [L2 底层连接器引擎：纯通用机制，0 行具体数据库协议]
│   ├── model.rs            # TableId、TableSpec、LogicalType、OpaqueCursor、ChangelogBatch、SinkCapabilities
│   ├── source_api.rs       # SourceMetadata、SplitEnumerator、SplitReader、MultiplexedCdcStream
│   ├── sink_api.rs         # SinkSchemaAdmin、TransactionalTableSink、SinkWriteOp
│   ├── coordinator.rs      # 4 种读模式调度、VOQ 表级隔离队列、只读快照对齐与大事务 Fjall 溢写
│   ├── lowering.rs         # 多级下降器：零计算直通快路径 / __op 保序直出 / 按需 VNode 局部净变更折叠
│   ├── fingerprint.rs      # 按 VNode 桶的 u64 模 2^64 加减可逆内容指纹（零查库对账与按桶自愈定位）
│   ├── schema_planner.rs   # 列名大小写归一、列扩宽校验、异步单表 DDL 切换、行镜像预检与动态键封顶
│   ├── dblog/              # 纯算法高低水位无锁状态机与复合主键编码辅助
│   ├── bridges/            # 通用 AdbcSqlBridge(配 RdbmsDialect) + 通用 IpcSidecarBridge
│   └── runner/             # 端到端同步编排、跨引擎安全转型、双窗口 2PC 恢复与多表 VOQ 驱动
│
├── deltaring-connectors/     # [L2 具体 Source / Sink 薄插件集合，按 Cargo Feature 编译]
│   ├── postgres/           # 原生 PG Source(游标分片 + pgoutput) + PG Sink(COPY + Upsert/Delete)
│   ├── mysql/              # 原生 MySQL Source(游标分片 + Binlog/GTID) + MySQL Sink
│   ├── lakehouse/          # 原生 Iceberg Source(清单游标分片 + 快照增量) + Sink(数据文件 + Equality Delete)
│   ├── olap/               # StarRocks / Doris / ClickHouse (含真实 DESCRIBE 反射 + 2PC __op 保序直写)
│   ├── mongodb/            # 受控展开/原样双模式 + _id 游标分片 + Change Streams + bulkWrite
│   ├── kafka/              # Kafka Source / Sink
│   └── dialects/           # SQL Server / Oracle / DB2 / Greenplum 的轻量 RdbmsDialect 方言模板
│
└── deltaring-gateway/        # [L2 服务协议层：承载 pgwire_srv、flight_mesh 与 async_batch]
```

### VOQ 表级隔离与快慢双路下降流

连接器接口保持纯同步签名（云存储插件在内部独立 I/O 线程封装异步调用）。入口按表分流至虚拟输出队列（VOQ）：纯搬运表走零拷贝直通快路径，有状态计算表进同步计算环；出口按目标能力自动选择保序直出或局部折叠：

```mermaid
flowchart LR
    SIO["源端IO线程"] -->|多表复用| VOQ["表级VOQ队列"]
    VOQ -->|纯同步直通| LOW["分层下降器"]
    VOQ -->|有状态计算| RING["同步计算环"]
    RING -->|ZSet批次| LOW
    LOW -->|保序流或净动作| KIO["目标IO线程"]
    KIO -->|凭证与指纹| CKPT["检查点清单"]
```

---

## 三、 职责边界总表（引擎 vs 插件）

| 领域 | 底层引擎 `deltaring-connector` 负责（写 1 遍） | 每个 Source 插件负责 | 每个 Sink 插件负责 |
| :--- | :--- | :--- | :--- |
| **类型与列名** | 定义 Arrow + `LogicalType` 标准；统一列名大小写归一与重名冲突报错；维护 1-bit `dlq_mask` | 源物理类型转 `Arrow + LogicalType`；单行越界/脏值打 `dlq_mask` | `Arrow + LogicalType` 转目标列类型；不识别任何源私有标记 |
| **启动预检** | 核对 `Source 行镜像能力` 与 `Sink 写入能力`（如整行重写目标遇缺失未改大字段的源，启动即拦截） | 如实声明是否输出完整前后行镜像（如 PG `REPLICA IDENTITY`、Mongo `updateLookup`） | 如实声明是否支持保序 `__op` 流、局部列更新、无主键删除、2PC 与在线改列 |
| **懒加载分片** | 按并发度拉取下一个分片、维护单一 `SplitCursor` 与少量在途分片、自适应调块大小、限速与单片重试 | 实现 `next_split(cursor, rows)`（按索引跳跃切下一片，支持 UUID/字符串/倾斜键）与 `read_split` | 按 `WriteMode`（追加 / 主键合并 / 覆盖分区或全表）落盘 |
| **CDC 与 VOQ** | 维护全局唯一 1 条实时流；按表分发 VOQ、过滤已提交旧位点、坏表熔断摘除；用 `Fjall` 对齐快照与溢写大事务 | 提供一致性位点栅栏、单连接多表事件流与安全最小位点确认 | 完全不感知上游是离线批还是实时流 |
| **异步表级 DDL** | 单表遇耗时 DDL 时仅将该表 VOQ 暂存至 `Fjall`，其余百表 0 停顿继续提交；改表完成后自动追平切回内存 | 离线每轮前查元数据，实时流捕获 DDL 后发 `SchemaChanged` 事件 | 实现 `inspect_table` 查线上真实列；把标准 `TableSchemaPlan` 翻译成自身 DDL 或空操作 |
| **分层下降写出** | ① 纯同步表绕过重计算零拷贝直通；② 支持 `__op` 的目标 0 哈希表保序直出；③ 需拆语句的目标仅在含撤回行时按 `VNode` 局部折叠 | 如实吐出 `ChangelogBatch`（含 2-bit `RowKind` `[+I,-U,+U,-D]`、旧键与变更列位图） | 按自身能力消费保序 `ChangelogStream` 或折叠后的 `Upsert / DeleteByKey` |
| **铁账与内容指纹** | 核对 Ring 四本铁账、下降器行数账，并维护每 `VNode` 的 `u64` 模 $2^{64}$ 加减可逆内容指纹，秒级定位内容漂移分桶 | 统计原始读取行数与源端解析死信行数 | 返回实际落库物理条数 `SinkReceipt` |
| **事务与恢复** | 生成确定性事务号 `deltaring_p{pid}_t{tid}_e{eid}`；原子持久化游标、在途分片与待提交凭证，崩溃后统一提交或回滚 | 序列化/反序列化 `OpaqueCursor` 与 `SplitCursor`；仅按全活跃表最小位点推进源端游标 | 按自身事务等级实现预提交、幂等提交与按事务号回滚 |

---

## 四、 引擎标准模型（Canonical IR）

### 1. 标准逻辑类型（`LogicalType`）

所有无法仅靠裸 Arrow 物理类型无损表达的跨库语义，统一写入 `Field::metadata["deltaring:logical_type"]`：

| `LogicalType` 标识 | 底层 Arrow 物理类型 | 解决的跨库语义问题 |
| :--- | :--- | :--- |
| `varchar(n)` / `char(n)` | `Utf8View` | 保留字符长度上限，感知 `VARCHAR(50) -> VARCHAR(200)` 扩宽，防止传统库与 MPP 写入截断 |
| `uint64` | `Decimal128(20, 0)` 或 `UInt64` | 承接 MySQL `BIGINT UNSIGNED` 等无符号 64 位整数，目标无 `UInt64` 时无损落 `DECIMAL(20,0)` |
| `decimal_var` | `Utf8View` | 承接 PG 无界 `NUMERIC`、Oracle 无精度 `NUMBER` 及超 38 位小数，防止静默截断 |
| `uuid` | `FixedSizeBinary(16)` 或 `Utf8View` | 对齐 PG `UUID`、SQL Server `UNIQUEIDENTIFIER` 与 Iceberg `uuid` |
| `json` / `bson` / `variant` | `Utf8View` 或 `BinaryView` | 对齐 PG `JSONB`、MySQL `JSON`、MongoDB 嵌套文档与 StarRocks/Doris/Iceberg 半结构化列 |
| `time_tz` / `timestamp_ltz` | `Utf8View` / `Timestamp(us, UTC)` | 区分带偏移时间与本地时区时间戳（Oracle `TIMESTAMP WITH LOCAL TIME ZONE` / MSSQL `DATETIMEOFFSET`） |
| `inet` / `geometry` / `xml` | `Utf8View` / `BinaryView` | 空间、网络与 XML 类型的跨库无损透传 |

### 2. 有序变更批（`ChangelogBatch`）、大小写归一与无主键表规则

- **`ChangelogBatch`**：包装零拷贝 `DeltaBatch`（保留 `z_weights` 与 `dlq_mask`），按需附带紧凑的 `RowKind`（`+I=0, -U=1, +U=2, -D=3`）列与 `changed_cols_mask`，既支撑 `deltaring-ring` 代数计算，又保留纯同步场景下的完整 CDC 操作语义与局部列补丁。
- **`TableSpec` 与大小写归一**：`TableSpec` 包含 `TableId { catalog, namespace, name }`、列定义、`pk_columns`（允许为空）、分区键与目标扩展参数（分桶列、副本数）。默认跨库转小写；若源表存在仅大小写不同的同名列且目标不区分大小写，启动前直接报错。
- **无主键表（`pk_columns` 为空）硬规则**：
  - 离线全量、离线追加、仅含 `INSERT` 的实时流：直接走 `Append` 或 `Overwrite`。
  - 含 `UPDATE / DELETE` 的实时流：源端必须开启全行前镜像（PG `REPLICA IDENTITY FULL`、MySQL `FULL`），局部折叠器自动切为**整行多重集计数（`row_bytes -> net_count`）**。若目标不支持单条重复行精确删除（如 StarRocks `DUPLICATE KEY` 或 Iceberg Equality Delete 会删光全部重复行），启动预检强制要求用户显式启用**变更审计追加表模式**（自动加 `_op`、`_commit_ts`、`_seq` 三列）或报错拦截。

---

## 五、 核心持久化状态与本地存储主索引

插件自身禁止落本地状态文件；所有断点、指纹与溢写数据统一归口到检查点清单与本地 `Fjall` 分区。

### 1. 检查点扩展结构（`ConnectorCheckpointState`）

随 `CheckpointManifest`（`manifest.json.tmp -> manifest.json`）原子落盘，彻底消除数十万分片 ID 撑爆清单的问题：

| 字段 | 类型与主键结构 | 用途与故障恢复行为 |
| :--- | :--- | :--- |
| `global_min_cursor` | `Option<OpaqueCursor>` | 所有非隔离表与未决事务的安全下界位点（严禁越过未提交事务起点或泄出合成 `sub_seq`，空闲无积压表自动对齐最新安全基础位点） |
| `table_ordinals` | `BTreeMap<String, u32>` | 以 `TableId::canonical_key` 为键固化每表唯一序号，确保增删表重启后 `deltaring_p{pid}_t{ord}_e{eid}` 永不漂移 |
| `table_progress` | `BTreeMap<String, TableSyncProgress>` | 以 `TableId::canonical_key` 为键，记录每表 `phase`、懒加载 `split_cursor`、在途分片与 `committed_cursor` |
| `vnode_fingerprints` | `BTreeMap<String, Vec<u64>>` | 可选开启：以 `TableId::canonical_key` 为键按 VNode 桶保存 `u64` 模 $2^{64}$ 加性同态内容指纹 |
| `schema_registry` | `BTreeMap<String, SchemaVersionEntry>` | 以 `TableId::canonical_key` 为键记录每表当前 `schema_ver`、列清单、主键与显式改名映射 `rename_map` |
| `pending_sink_tokens` | `Vec<PendingSinkCommit>` | 真 2PC 目标的预备凭证 `(table_id, epoch_id) -> PreparedToken`；落盘后若崩溃，重启强制走幂等 `commit_epoch` |
| `inflight_epoch_fences` | `BTreeMap<String, InFlightEpochFence>` | 非 2PC 目标在 `commit_epoch` 前锁定的本批上界栅栏 `(epoch_id, txn_label, payload_hash, upper_cursor, split_desc, split_cursor)`，防崩溃重组合批或分片漂移丢数 |

### 2. 本地 `Fjall` 四大有界临时键值区（防 `4C8G` 内存打爆与跨表阻塞）

| 分区名 | 主键编码（大端序保序） | 值内容 | 生命周期与清理时机 |
| :--- | :--- | :--- | :--- |
| `cdc_txn_spill` | `(xid: u64, seq: u64)` | 序列化事务内事件（含 Arrow IPC Schema） | 单笔未决大事务超预算时写入；`Commit` 解码成功后再清理，启动时自动清空残留前缀 |
| `voq_backlog` | `(table_id: u32, seq: u64)` | 序列化保序 `SlotItem`（`Data` 与 `Control`） | 单表先排空改表前内存段再切入溢写态，将后续数据与控制屏障统一保序落盘，不阻塞其余百表 |
| `snap_reconcile` | `(table_id: u32, pk_bytes)` | `(cursor, UpsertRow \| Delete)` | `SnapshotThenCdc` 活跃分片期间写入重叠窗口变更；该分片对齐发出后立即清空 |
| `epoch_consolidate` | `(table_id: u32, vnode: u16, key)` | 净动作与最新行（或整行计数） | 仅在需拆语句且单 Epoch 局部折叠超 `64 MB` 时溢写；本 Epoch 生成写出批后立即清空 |

---

## 六、 主流程状态流转

### 1. 单表游标分片转实时状态流（`SnapshotThenCdc`）

```mermaid
stateDiagram-v2
    [*] --> 游标发牌
    游标发牌 --> 读片对齐: next_split加low栅栏
    读片对齐 --> 追高水位: 读完取high栅栏
    追高水位 --> 游标发牌: 仍有下一分片
    追高水位 --> 纯实时流: 游标耗尽且流已越界
    读片对齐 --> 清空重来: 收到TRUNCATE
    纯实时流 --> 单表缓冲: 目标慢DDL暂存VOQ
    单表缓冲 --> 纯实时流: DDL完成追平缓冲
```

- **中途 `TRUNCATE` 兜底**：在 `读片对齐` 或 `追高水位` 阶段收到该表 `TRUNCATE` 时，引擎立即作废该表 `split_cursor` 与在途分片、清空 `snap_reconcile` 并下发目标清空指令，直接切入 `纯实时流`。

### 2. 目标端两阶段提交状态流（`Sink 2PC`）

```mermaid
stateDiagram-v2
    [*] --> 写入中: begin_epoch
    写入中 --> 已预提交: prepare返回凭证
    写入中 --> 已回滚: 写入报错调abort
    已预提交 --> 清单已落盘: 原子写manifest
    已预提交 --> 已回滚: 落盘前崩溃重启清理
    清单已落盘 --> 已完成: 幂等commit成功
```

---

## 七、 核心接口契约（Rust 签名骨架）

```rust
/// Source 必选接口 1：只读元数据与行镜像能力发现
pub trait SourceMetadata {
    fn capabilities(&self) -> SourceCapabilities;
    fn list_tables(&mut self, filter: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError>;
    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError>;
}

/// Source 必选接口 2：FLIP-27 风格游标懒加载分片发牌器与无状态读取器（免疫 UUID/字符串/倾斜主键与清单膨胀）
pub trait SplitEnumerator {
    fn next_split(
        &mut self,
        spec: &TableSpec,
        cursor: Option<&SplitCursor>,
        target_rows: usize,
    ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError>;
}

pub trait SplitReader {
    fn read_split(
        &mut self,
        spec: &TableSpec,
        split: &SplitDesc,
    ) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError>;
}

/// Source 可选接口 3：实例级单连接多表实时变更流（不支持 CDC 的 MPP 等源不实现）
pub trait MultiplexedCdcStream {
    /// 获取与 MVCC 可见性对齐的位点栅栏（优先用导出快照或活跃事务排空，禁止裸读未提交可见的物理日志位点）
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError>;
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError>;
    fn ack_cursor(&mut self, min_committed: &OpaqueCursor) -> Result<(), ConnectorError>;
}

/// Sink 接口 1：声明真实能力、查询线上表结构、执行标准演进计划
pub trait SinkSchemaAdmin {
    fn capabilities(&self) -> SinkCapabilities;
    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError>;
    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError>;
}

/// Sink 接口 2：单表作用域的两阶段写入器（绑定单一目标表，天然对齐 (table_id, epoch_id) 恢复凭证）
pub trait TransactionalTableSink {
    fn table_id(&self) -> &TableId;
    fn capabilities(&self) -> SinkCapabilities;
    fn begin_epoch(&mut self, txn_label: &str, epoch_id: u64, mode: WriteMode) -> Result<(), ConnectorError>;
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError>;
    fn prepare_epoch(&mut self, txn_label: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError>;
    /// 必须幂等：若该凭证或 txn_label 在服务端已生效（上次网络丢回包），直接返回成功
    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError>;
    fn abort_by_label(&mut self, txn_label: &str, token: Option<&PreparedToken>) -> Result<(), ConnectorError>;
}

/// 传统关系库轻量方言接口（挂载于引擎内置 AdbcSqlBridge，每个传统库仅需 ~150 行实现）
pub trait RdbmsDialect: Send + Sync {
    fn dialect_name(&self) -> &'static str;
    fn quote_ident(&self, ident: &str) -> Result<String, ConnectorError>;
    fn to_logical_field(&self, col_name: &str, raw_type: &str, precision: Option<i32>, scale: Option<i32>) -> Field;
    fn render_sql_type(&self, field: &Field) -> Result<String, ConnectorError>;
    fn build_next_split_query(&self, spec: &TableSpec, has_cursor: bool, target_rows: usize) -> Result<String, ConnectorError>;
    fn build_read_split_query(&self, spec: &TableSpec, split: &SplitDesc) -> Result<String, ConnectorError>;
    fn build_dml_sql(&self, spec: &TableSpec, kind: DmlKind) -> Result<String, ConnectorError>;
}
```

其中：
- `SinkWriteOp` 包含：`OrderedChangelog(&ChangelogBatch)`（供 StarRocks/Doris `__op`、Kafka、审计表 **0 哈希表直写**）、`Upsert { batch, changed_cols_mask }`、`DeleteByKey(&RecordBatch)`、`DeleteExactRows(&RecordBatch)`、`Append(&RecordBatch)`、`OverwritePartition { partition, batch }`。
- **进程外 Sidecar 桥接规约（`IpcSidecarBridge`）**：复用现有 `ipc_sidecar` 帧头与 `arrow-ipc 60.2`，控制消息（发现表、求下一分片、拉位点、预提交/提交/回滚）走轻量 JSON 控制帧，数据批走零拷贝 Arrow IPC 流；子进程异常退出或返回截断帧时，宿主自动清理旧进程并从 `SplitCursor` 或 `manifest` 位点重试。

---

## 八、 关键高风险场景与超越竞品的核心机制

### 1. 四种读取模式、懒加载抗倾斜分片与零写权限快照衔接

引擎统一驱动 `FullSnapshot`、`IncrementalBatch`、`SnapshotThenCdc`、`CdcOnly` 四种模式：
- **游标跳跃分片（通杀倾斜键与非数值主键）**：`SplitEnumerator::next_split` 每次从上次末尾主键执行单次索引跳跃（`WHERE pk > $last ORDER BY pk LIMIT 1 OFFSET $target_rows`），耗时 `< 1 ms`，不预先生成全部分片；无主键表自动降级为指定索引列（带 `lookback_ms` 回看去重）或物理块游标（PG `ctid` / Oracle `ROWID` / 数据湖清单文件下标）。
- **纯只读无锁 `SnapshotThenCdc`（消除 MVCC 可见性竞态）**：
  - 全程不向源库写任何水印表，原生适配金融/政企只读从库。
  - 禁止裸调 `current_lsn()` 当边界（日志落盘瞬间事务可能尚未内存可见）：`fence_cursor()` 优先采用 **A 档导出快照**（如 PG `EXPORT_SNAPSHOT` 跨连接共享同一事务视图，零竞态直切 WAL）；无快照导出能力时采用 **B 档活跃事务排空栅栏**（`low_fence` 回退至最老未决事务起点，`high_fence` 等待已落日志事务全部可见后在 `Fjall` `snap_reconcile` 内按主键覆盖修正）。

### 2. 三路分层下降写出（消除无谓哈希开销）与同态内容指纹

- **三路按需下降（`lowering.rs`）**：
  1. **零计算直通路**：无状态计算的同步表绕过重型算子编码，直接切片转发 Arrow `View` 列存块；
  2. **保序流直出路**：目标声明 `accepts_ordered_op_stream = true`（如 StarRocks Primary Key、Doris MoW、Kafka）时，直接映射 1 字节 `__op` 列流式写出，**0 哈希表、0 行拷贝**；
  3. **局部按需折叠路**：仅当目标必须拆分为 `UPSERT` 与 `DELETE` 语句（如 PG/MySQL/MongoDB/Iceberg）**且当前批次确实含 `-1` 撤回行**时，才在已按主键哈希的 `VNode` 分片内做末值胜出折叠（95% 纯插入/离线批次直接走无折叠快路径）；显式主键删除墓碑（`RowKind::Delete` 或 `frame_flags::KEY_ONLY_DELETES`）与局部镜像 `-U` 占位（`RowKind::UpdateBefore`）严格区分，既杜绝全 `NULL` 负载更新后删除残留僵尸行，也杜绝连续 `MINIMAL` 局部更新冲掉前序已改列。
- **`VNode` 同态滚动内容指纹（`fingerprint.rs`）**：按每行规范化字节计算确定性 `h = deterministic_hash64(pk, canonical_row)`。对具备完整前后行镜像的流（如 `REPLICA IDENTITY FULL`、MySQL `FULL` 或计算环内 Z-set 流），零状态执行 `acc.wrapping_add(h)` / `acc.wrapping_sub(h)`；对仅带主键删除或无旧值覆盖的流（如 PG 默认复制身份），在本地 `Fjall` 维护每行 `16B` 的 `(pk_hash -> last_row_hash)` 查旧哈希抵消后再累加新哈希。因模 $2^{64}$ 加法具备交换律与可逆性，无论批大小与更新顺序如何变化，源与目标对应 `VNode` 桶指纹必逐比特相等，无需全表扫库即可 `O(1)` 定位内容漂移的 `1/65,536` 分桶单独重刷。

### 3. 表级 VOQ 异步 DDL 隔离、坏表熔断、未改大字段与动态键封顶

- **一表改表绝不卡全库**：多表整库同步时，若表 A 触发耗时的目标端 `ALTER TABLE`，仅表 A 的 `Sink` 暂停并将后续事件写入 `Fjall` `voq_backlog`，其余百张表继续走内存队列毫秒级提交；表 A 改表完成后自动消费积压追平。
- **坏表自动隔离保源库磁盘**：单表连续报错或落后超 `max_table_lag_bytes` 时，引擎自动将其置为 `Quarantined` 摘除出活跃位点计算，严防单张故障表拖住 PG 复制槽撑爆主库磁盘；修复后该表单独走增量快照追回。
- **未改大字段（Unchanged TOAST / 局部更新）预检拦截**：若目标仅支持整行重写（如 Iceberg 数据文件）而源端未开整行镜像（如 PG 未开 `REPLICA IDENTITY FULL` 或 MongoDB 未开 `updateLookup`），引擎启动预检直接报错拦截，防止把未修改的历史大文本静默覆盖成 `NULL`。
- **MongoDB 动态键爆炸封顶**：展开模式内置 `max_expanded_columns`（默认 `128` 列），超限动态键与类型多态字段自动归入 `_overflow_json` 列，防止动态业务键触发上万次 `ALTER TABLE` 锁死下游。

### 4. 两阶段提交崩溃窗口与真实事务等级

`SinkCapabilities` 按目标真实能力分三档，不伪造虚假语义：
- **Tier-1 真两阶段提交（StarRocks/Doris 2PC、PG/MySQL/Oracle XA）**：使用确定性事务名 `deltaring_p{pid}_t{ord}_e{eid}`。`prepare_epoch` 在目标端落预备日志后，`manifest.json` 落盘保存 `pending_sink_tokens`（连同本批死信持久化）；落盘前崩溃调 `abort_by_label` 回滚孤儿预备事务，落盘后崩溃对 `pending_sink_tokens` 只执行幂等 `commit_epoch`。
- **Tier-2 乐观锁原子提交（Iceberg v2 / Delta）与 Tier-3 幂等/单事务重放（单事务账本、ADBC、MongoDB `bulkWrite`）**：严禁在 `prepare_epoch` 提前做不可逆提交。先在 `manifest.json` 写入 `inflight_epoch_fences` 锁死本批 `epoch_id`、流式上界游标 `upper_cursor` 与离线分片描述符 `split_desc`（此时尚不推进 `committed_cursor` 与铁账），再在 `commit_epoch` 执行单事务提交或元数据 CAS，提交返回后原子推进位点并清除栅栏；崩溃重启时，流式队列必须集齐 `upper_cursor` 后才按原边界切出重放段，离线快照直接复用 `split_desc` 锁定原区间（若并发源改导致 `payload_hash` 变化则在幂等 `Upsert` 目标用重放子标签覆盖刷新），既不漏写新合并行也不重复入账。

---

## 九、 各异构系统落地映射简表

| 系统类别 | Source 薄插件实现范围 | Sink 薄插件实现范围 | 接入轨道 |
| :--- | :--- | :--- | :--- |
| **PostgreSQL** | `pg_catalog` + 索引游标/`ctid` 分片 + `pgoutput`（优先导出快照） | 微批直走多值 SQL；大批走 `COPY (FORMAT BINARY)`（单事务用 `TEMP` 表、`PREPARE TRANSACTION` 用 `UNLOGGED` 暂存表避开 `55000` 限制，纯追加类型对齐时直灌目标表）+ 集合级 `ON CONFLICT DO UPDATE` / `DELETE ... USING` | 原生 Safe Rust |
| **MySQL** | `information_schema` + 索引游标分片 + Binlog Row v2 / GTID（含零日期 `1-bit` 死信旁路） | DDL 严格置事务外防隐式提交；`AS _qn ON DUPLICATE KEY UPDATE` / 局部列更新 / `DELETE` + 单事务账本或 `XA` 2PC | 原生 Safe Rust |
| **SQL Server / Oracle / DB2** | 离线走 `AdbcSqlBridge + RdbmsDialect`；CDC 走 `IpcSidecarBridge` | 走 `AdbcSqlBridge + RdbmsDialect`（拼 `MERGE INTO` / `DELETE` / `XA`） | ADBC + Sidecar |
| **MongoDB** | `_id` 游标分片 + Change Streams；支持受控列展开或单列原样文档 | `inspect_table` 免 DDL；`write_op` 调 `bulkWrite(ReplaceOne/UpdateOne/DeleteOne)` | Sidecar（后期可原生） |
| **Iceberg / Delta** | 清单文件下标游标分片；按快照链扫增量清单 | 写 Parquet 数据文件 + Equality Delete 文件；CAS 提交写 `epoch_id` | 原生 Safe Rust |
| **StarRocks / Doris / CK** | 仅实现 `Metadata + SplitEnumerator/Reader`（自动跑离线全量/增量） | `DESCRIBE` 读真实表结构；直收 `OrderedChangelog` 映射 `__op` 走 2PC | 原生 Safe Rust |

---

## 十、 分阶段演进路径

1. **阶段 1（立引擎骨架与无损平移）**：新建 `deltaring-connector`（含游标分片协议、VOQ 协调器、三路下降器、同态指纹核与通用桥）、`deltaring-connectors`、`deltaring-gateway`，将现存 PG、Iceberg、StarRocks/Doris、Kafka、ADBC、Sidecar 与网关代码迁入并清理旧包，确保现有 267 项单测与全部真实容器测试 100% 通过。
2. **阶段 2（兑现差异化核心能力）**：落地 StarRocks/Doris `DESCRIBE` 反射与 `OrderedChangelog` 零哈希表 `__op` 直写、Iceberg Source + Equality Delete、PG Sink，并用真库压测验证“单表慢 DDL 不卡其余百表”、“大表倾斜游标分片”与“VNode 同态指纹秒级抓篡改”。
3. **阶段 3（横向扩展异构矩阵）**：依次接入原生 MySQL（Source+Sink）、基于 `AdbcSqlBridge` 的 SQL Server / Oracle 方言模板，以及基于 `IpcSidecarBridge` 的 MongoDB 双向连接器。
4. **阶段 4（端到端同步编排、两阶段崩溃恢复与跨异构真库混沌对账）**：在 `deltaring-connector::runner` 收口通用端到端同步驱动（跨引擎类型安全对齐与单行溢出 `1-bit` 死信分流、原子检查点落盘、`manifest.json` 落盘前后双窗口 2PC 恢复、`VoqCoordinator` 多表在线改表/坏表隔离编排），并通过 PG 16、MySQL 8.0、Iceberg v2、StarRocks 与 MongoDB Sidecar 跨库混沌与 `VNode` 内容指纹逐桶相等验收。
