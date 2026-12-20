# DeltaRing — 异构连接器分层架构设计（N × M 双向同步）

> **定位**：定义支持关系型库（PostgreSQL 及 RDS/PolarDB/Supabase/Neon/openGauss、MySQL / MariaDB / TiDB / OceanBase / PolarDB、SQL Server / Oracle）、文档库（MongoDB）、消息与缓存（Kafka + Schema Registry、NATS JetStream、Redis / Valkey）、搜索引擎（Elasticsearch / OpenSearch）、数据湖与云对象存储（Iceberg v2 / REST Catalog / Hive Files 覆盖 S3/OSS/COS/R2/MinIO）、分析型与云数仓（StarRocks / Doris / ClickHouse / BigQuery / Snowflake）及通用 HTTP/Webhook 批量目标的统一连接器架构。
> **核心超越点**：吸收 Flink FLIP-27 动态游标分片与两阶段提交精华，同时通过 **Arrow 列存零拷贝快路径、统一原生 `rustls` TLS/HTTPS 与 Keep-Alive 连接池、交换机 VOQ 表级虚拟队列异步 DDL 隔离、1-bit 旁路死信、VNode 加性同态内容指纹**，根治传统 JVM 同步工具“吃内存、拆封包慢、一表改表全库卡停、单行异常炸流、跑完不敢信数据对不对”五大顽疾。
> **关联文档**：[DIRECTORY_DESIGN.md](DIRECTORY_DESIGN.md) · [REQUIREMENTS_AND_ROADMAP.md](../REQUIREMENTS_AND_ROADMAP.md) · [历史设计原稿（已归档）](deltaring_v3_0.md)

---

## 一、 设计目标与边界原则

1. **微内核零侵入**：`deltaring-core`（L0）、`deltaring-state`（L1）、`deltaring-ring`（L1）、`deltaring-plan`（L2）、`deltaring-wasm`（L2）保持不变；绑核计算线程不引入异步运行时，也不直接执行阻塞网络或磁盘读写。
2. **N + M 解耦**：源与目标严禁直接感知彼此方言。所有源只翻译到引擎标准模型（`N` 份），所有目标只从引擎标准模型翻译出去（`M` 份）。
3. **底层引擎与具体插件一刀切开**：
   - **底层连接器引擎（全局唯一 1 份）**：负责懒加载分片发牌、VOQ 表级隔离队列、只读快照与 CDC 对齐、大事务溢写、按目标能力分层下降写出、表结构演进规划、同态指纹对账、统一 `TlsConfigSpec` 与共享 `ureq` Keep-Alive 连接池、限速反压与两阶段检查点恢复。
   - **各 Source / Sink 实现（薄插件）**：只负责本系统的连接协议与 TLS 升级、方言类型转换、游标式下一分片切分、单分片读取、单连接变更解码、真实表结构查询与物理落库；**严禁插件私自起线程池、私自写本地断点文件或私自算增删抵消**。
4. **双轨接入隔离重依赖**：
   - 高频且协议清晰的系统（PG / MySQL / Kafka+SR / Iceberg+REST / Hive Files / StarRocks / Doris / ClickHouse / Elasticsearch / OpenSearch / Redis / Valkey / NATS / BigQuery / Snowflake / HTTP Bulk）用纯 Safe Rust 原生插件按 Cargo Feature 编译，全程零 `tokio`、零 `gRPC`/`tonic`、零 `apache-avro`、统一基于 `rustls`（`ring`）、`ureq` 连接池与 `rsa` RS256 JWT 实现加密传输与认证；
   - 驱动厚重或带 C/异步运行时依赖的系统走独立进程隔离轨道：Oracle / SQL Server 走 **ADBC 子进程隔离 + SQL 方言模板** 与 **Arrow IPC Sidecar**；MongoDB 走基于官方 **`mongodb = "=3.6.0"` + `bson 3.1`** 的独立进程 **`deltaring-mongo-sidecar`**（含 TLS 与 `--doctor` 探针），确保主二进制始终零 `mongodb` 且 `#![forbid(unsafe_code)]`。

---

## 二、 模块切分与快慢双路数据流

职责单一的 L2 Crate 分层清晰，插件模块之间禁止横向互相引用：

```text
crates/
├── deltaring-connector/      # [L2 底层连接器引擎：纯通用机制，0 行具体数据库协议，0 tokio]
│   ├── model.rs            # TableId、TableSpec、LogicalType、OpaqueCursor、ChangelogBatch、SinkCapabilities
│   ├── source_api.rs       # SourceMetadata、SplitEnumerator、SplitReader、MultiplexedCdcStream
│   ├── sink_api.rs         # SinkSchemaAdmin、TransactionalTableSink、SinkWriteOp
│   ├── coordinator.rs      # 4 种读模式调度、VOQ 表级隔离队列、只读快照对齐与大事务 Fjall 溢写
│   ├── lowering.rs         # 多级下降器 + lowering_compact.rs(零拷贝 Row HashMap 局部折叠与单批直通)
│   ├── fingerprint.rs      # 按 VNode 桶（2^k 位掩码快路径）的 u64 模 2^64 加减可逆内容指纹
│   ├── schema_planner.rs   # 列名大小写归一、列扩宽校验、异步单表 DDL 切换、行镜像预检与新列策略
│   ├── dblog/              # 纯算法高低水位无锁状态机与复合主键编码辅助
│   ├── bridges/            # 通用 adbc_bridge(配 RdbmsDialect / AdbcSessionConfig) + 通用 IpcSidecarBridge(DIPC v1)
│   ├── job/                # yaml-rust2 严格 YAML 1.2、TlsConfigSpec、共享 ureq Keep-Alive http_agent、webhook、status/metrics
│   └── runner/             # 端到端同步编排、8 路多表并行回填、跨引擎安全转型、双窗口 2PC 恢复、死信仓、对账修复与影子沙盒
│
├── deltaring-connectors/     # [L2 具体 Source / Sink 薄插件集合，按 Cargo Feature 编译，默认 0 tokio / 0 gRPC]
│   ├── tls_transport.rs    # 统一 SyncTransport（rustls ring 后端）与 TLS 升级后 64 KiB BufReader
│   ├── auth_crypto.rs      # 硬件加速 SCRAM-SHA-256 / MD5 / RSA-OAEP / CRC32C 认证与校验
│   ├── auth_jwt.rs         # 纯 Rust RS256 JWT 签发与自动缓存刷新（BigQuery SA / Snowflake Key-Pair 共用）
│   ├── http_sync.rs        # 复用共享 ureq Keep-Alive 连接池的同步 HTTP/HTTPS 客户端（含 http_callout.rs）
│   ├── cdc_buffered.rs     # 通用双线程有界队列 BufferedCdcStream（解耦 WAL/Binlog 读套接字与下游解码提交）
│   ├── formats/            # 5 类流编解码 + Confluent/Redpanda/Karapace Schema Registry（纯 Rust Avro / Protobuf / JSON Schema）
│   ├── postgres/           # 原生 PG Source(TLS + 云衍生库适配 + pg_stats/COPY BINARY/TEXT + pgoutput v1/v2 二进制白名单) + PG Sink(COPY BINARY 2PC)
│   ├── mysql/              # 原生 MySQL Source(TLS + MariaDB/TiDB/OceanBase/PolarDB 识别 + O(1) 范围分片 + 直写 Arrow Binlog/GTID/Zstd) + MySQL Sink(XA 2PC)
│   ├── lakehouse/          # 统一 S3/OSS/COS/R2(IAM/IRSA/IMDSv2) + Iceberg v2(4 路流式 Parquet + C4 合并) + REST(OAuth2/SigV4/vended creds) + Hive Files + doctor
│   ├── olap/               # StarRocks / Doris (多 FE HA + DESCRIBE 反射 + HTTPS Keep-Alive 2PC __op 直写)
│   ├── clickhouse/         # 原生 ClickHouse(prepare 预编码 + 4 路并行 ArrowStream POST + CollapsingMergeTree Z-set Sign 直映)
│   ├── kafka/              # 纯 Rust Kafka 线协议 Source/Sink(TLS + SASL + 4 压缩 + 5 编解码 + Schema Registry + 缓冲复用)
│   ├── search/             # 原生 Elasticsearch / OpenSearch(PIT/search_after 切片源 + 并发 HTTPS _bulk NDJSON 写入与 429 重试)
│   ├── redis/              # 纯 Rust 同步 RESP2/RESP3 流水线 TCP+rustls + Cluster CRC16(SCAN/XREAD CDC 源 + Hash/JSON/Stream 写入)
│   ├── nats/               # 纯 Rust 同步 TCP+rustls NATS JetStream Pull 源 + Nats-Msg-Id 去重写入
│   ├── bigquery/           # 纯 HTTPS REST BigQuery(RS256 SA JWT + tabledata/query 源 + Parquet/NDJSON Load Job & 暂存 MERGE 写入)
│   ├── snowflake/          # 纯 HTTPS SQL REST API v2 Snowflake(Key-Pair RS256 JWT + direct_sql / external_s3_stage Parquet COPY INTO)
│   ├── http_sink/          # 通用 REST/Webhook 并发批量目标(json_array/ndjson/cdc_json + Basic/Bearer/ApiKey/HMAC-SHA256 + Idempotency-Key)
│   ├── mongodb/            # 轻量 Sidecar 适配壳与受控展开/原样模型（重驱动完全隔离在 bins/deltaring-mongo-sidecar）
│   └── dialects/           # SQL Server / Oracle 的轻量 RdbmsDialect 方言模板
│
└── deltaring-gateway/        # [L2 外呼内核层：专注 async_batch 3-Pass 微批、L0 录播缓存与会话预算封顶]
```

### VOQ 表级隔离与快慢双路下降流

连接器接口保持纯同步签名（外置 Sidecar 经标准 `DIPC` 管道通信）。入口按表分流至虚拟输出队列（VOQ）：纯搬运表走零拷贝直通快路径，有状态计算表进同步计算环；出口按目标能力自动选择保序直出或局部折叠：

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
| **加密与传输** | 统一 `TlsConfigSpec` 校验（`Require == VerifyFull`，HTTPS 禁用 `prefer`/`verify_ca`/`server_name`）与共享 `ureq` Keep-Alive 连接池 | TCP 协议完成 TLS 升级后套 64 KiB `BufReader`；HTTP 协议直接复用 `build_ureq_agent` | 复用同一 `TlsConfigSpec` 与连接池；S3 SigV4 精确剥离默认 `:80`/`:443` 端口 |
| **类型与列名** | 定义 Arrow + `LogicalType` 标准；统一列名大小写归一与重名冲突报错；维护 1-bit `dlq_mask` | 源物理类型转 `Arrow + LogicalType`；单行越界/脏值打 `dlq_mask` | `Arrow + LogicalType` 转目标列类型；不识别任何源私有标记 |
| **启动预检** | 核对 `Source 行镜像能力` 与 `Sink 写入能力`（如整行重写目标遇缺失未改大字段的源，启动即拦截） | 如实声明是否输出完整前后行镜像（如 PG `REPLICA IDENTITY`、Mongo `updateLookup`） | 如实声明是否支持保序 `__op` 流、局部列更新、无主键删除、2PC 与在线改列 |
| **懒加载分片** | 按并发度拉取下一个分片、维护单一 `SplitCursor` 与少量在途分片、自适应调块大小、限速与单片重试 | 实现 `next_split(cursor, rows)`（按索引跳跃切下一片，支持 UUID/字符串/倾斜键）与 `read_split` | 按 `WriteMode`（追加 / 主键合并 / 覆盖分区或全表）落盘 |
| **CDC 与 VOQ** | 维护全局唯一 1 条实时流；按表分发 VOQ、过滤已提交旧位点、坏表熔断摘除；用 `Fjall` 对齐快照与溢写大事务 | 提供一致性位点栅栏、单连接多表事件流与安全最小位点确认 | 完全不感知上游是离线批还是实时流 |
| **异步表级 DDL** | 单表遇耗时 DDL 时仅将该表 VOQ 暂存至 `Fjall`，其余百表 0 停顿继续提交；改表完成后自动追平切回内存 | 离线每轮前查元数据，实时流捕获 DDL 后发 `SchemaChanged` 事件 | 实现 `inspect_table` 查线上真实列；把标准 `TableSchemaPlan` 翻译成自身 DDL 或空操作 |
| **分层下降写出** | ① 纯同步表绕过重计算零拷贝直通；② 支持 `__op` 的目标 0 哈希表保序直出；③ 需拆语句的目标仅在含撤回行时按 `VNode` 局部折叠 | 如实吐出 `ChangelogBatch`（含 2-bit `RowKind` `[+I,-U,+U,-D]`、旧键与变更列位图） | 按自身能力消费保序 `ChangelogStream` 或折叠后的 `Upsert / DeleteByKey` |
| **铁账与内容指纹** | 核对 Ring 五项守恒账本、下降器行数账，并维护每 `VNode` 的 `u64` 模 $2^{64}$ 加减可逆内容指纹，秒级定位内容漂移分桶 | 统计原始读取行数与源端解析死信行数 | 返回实际落库物理条数 `SinkReceipt` |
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
- **`TableSpec` 与大小写归一**：`TableSpec` 包含 `TableId { catalog, namespace, name }`、列定义、`pk_columns`（允许为空）、分区键与目标扩展参数。默认跨库转小写；若源表存在仅大小写不同的同名列且目标不区分大小写，启动前直接报错。
- **无主键表（`pk_columns` 为空）硬规则**：
  - 离线全量、离线追加、仅含 `INSERT` 的实时流：直接走 `Append` 或 `Overwrite`。
  - 含 `UPDATE / DELETE` 的实时流：源端必须开启全行前镜像（PG `REPLICA IDENTITY FULL`、MySQL `FULL`），局部折叠器自动切为**整行多重集计数（`row_bytes -> net_count`）**。若目标不支持单条重复行精确删除，启动预检强制要求用户显式启用**变更审计追加表模式**或报错拦截。

---

## 五、 核心持久化状态与本地存储主索引

插件自身禁止落本地状态文件；所有断点、指纹与溢写数据统一归口到检查点清单与本地 `Fjall` 分区。

### 1. 检查点扩展结构（`ConnectorCheckpointState`）

随 `CheckpointManifest`（`manifest.json.tmp -> manifest.json` + 父目录 `fsync`）原子落盘：

| 字段 | 类型与主键结构 | 用途与故障恢复行为 |
| :--- | :--- | :--- |
| `global_min_cursor` | `Option<OpaqueCursor>` | 所有非隔离表与未决事务的安全下界位点（严禁越过未提交事务起点或泄出合成 `sub_seq`） |
| `table_ordinals` | `BTreeMap<String, u32>` | 以 `TableId::canonical_key` 为键固化每表唯一序号，确保增删表重启后 `deltaring_p{pid}_t{ord}_e{eid}` 永不漂移 |
| `table_progress` | `BTreeMap<String, TableSyncProgress>` | 以 `TableId::canonical_key` 为键，记录每表 `phase`、懒加载 `split_cursor`、在途分片与 `committed_cursor` |
| `vnode_fingerprints` | `BTreeMap<String, Vec<u64>>` | 可选开启：以 `TableId::canonical_key` 为键按 VNode 桶保存 `u64` 模 $2^{64}$ 加性同态内容指纹 |
| `schema_registry` | `BTreeMap<String, SchemaVersionEntry>` | 以 `TableId::canonical_key` 为键记录每表当前 `schema_ver`、列清单、主键与显式改名映射 `rename_map` |
| `pending_sink_tokens` | `Vec<PendingSinkCommit>` | 真 2PC 目标的预备凭证 `(table_id, epoch_id) -> PreparedToken`；落盘后崩溃重启强制走幂等 `commit_epoch` |
| `inflight_epoch_fences` | `BTreeMap<String, InFlightEpochFence>` | 非 2PC 目标在 `commit_epoch` 前锁定的本批上界栅栏，防崩溃重组合批或分片漂移丢数 |

### 2. 本地 `Fjall` 四大有界临时键值区

| 分区名 | 主键编码（大端序保序） | 值内容 | 生命周期与清理时机 |
| :--- | :--- | :--- | :--- |
| `cdc_txn_spill` | `(xid: u64, seq: u64)` | 序列化事务内事件（含 Arrow IPC Schema） | 单笔未决大事务超预算时写入；`Commit` 解码成功后再清理，启动时清空残留前缀 |
| `voq_backlog` | `(table_id: u32, seq: u64)` | 序列化保序 `SlotItem`（`Data` 与 `Control`） | 单表先排空改表前内存段再切入溢写态，将后续数据与控制屏障保序落盘，不阻塞其余百表 |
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

- **中途 `TRUNCATE` 处理策略**：在 `读片对齐` 或 `追高水位` 阶段收到该表 `TRUNCATE` 时，引擎立即作废该表 `split_cursor` 与在途分片、清空 `snap_reconcile` 并下发目标清空指令，直接切入 `纯实时流`。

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

## 七、 核心接口契约与关键机制

1. **Source 三接口**：`SourceMetadata`（只读元数据与行镜像声明）、`SplitEnumerator` / `SplitReader`（FLIP-27 风格游标懒加载分片）、`MultiplexedCdcStream`（实例级单连接多表实时变更流与 `fence_cursor`）。
2. **Sink 双接口**：`SinkSchemaAdmin`（`inspect_table` 实时表结构查询与 `apply_plan`）与 `TransactionalTableSink`（`begin_epoch` / `write_op` / `prepare_epoch` / 幂等 `commit_epoch` / `abort_by_label`）。
3. **三路分层下降写出（`lowering.rs` + `lowering_compact.rs`）**：
   - **零计算直通路**：无状态搬运表绕过重计算直接切片转发 Arrow `View` 列存块；
   - **保序流直出路**：支持 `accepts_ordered_op_stream = true` 的目标（StarRocks / Doris / ClickHouse `CollapsingMergeTree` / Kafka）直接流式写出，**0 哈希表、0 行拷贝**；
   - **局部按需折叠路**：仅当目标必须拆分为 `UPSERT` 与 `DELETE` 且批次含 `-1` 撤回行时，基于零拷贝 `hashbrown::HashMap<arrow_row::Row<'_>, ...>` 做末值胜出折叠并按确定性顺序发射；显式主键删除标记（`RowKind::Delete` 或 `frame_flags::KEY_ONLY_DELETES`）与局部镜像 `-U` 占位（`RowKind::UpdateBefore`）严格区分。
4. **`VNode` 同态滚动内容指纹（`fingerprint.rs`）**：按 `deterministic_hash64(pk, canonical_row)` 执行模 $2^{64}$ 加减可逆累加（2 的幂分桶使用位掩码与批量 `write_batch` 优化），无须全表扫库即可 `O(1)` 定位内容漂移的 `1/65,536` 分桶单独重刷。
5. **表级 VOQ 异步 DDL、坏表熔断与动态键封顶**：一表慢 DDL 写入 `voq_backlog` 不卡其余百表；连续故障表置为 `Quarantined` 防止撑爆复制槽磁盘；MongoDB 展开模式默认 `max_expanded_columns = 128`，超限键归入 `_overflow_json`。
6. **三档真实事务等级**：Tier-1 真 2PC（StarRocks/Doris 2PC、PG `PREPARE TRANSACTION`、MySQL `XA`）、Tier-2 乐观锁原子提交（Iceberg v2 S3 `If-None-Match` CAS）与 Tier-3 幂等/单事务重放（单事务账本、ADBC、ClickHouse 去重令牌、MongoDB `bulkWrite`），全部绑定 `pending_sink_tokens` 或 `inflight_epoch_fences`。

---

## 八、 各异构系统落地映射简表

| 系统类别 | Source 薄插件实现范围 | Sink 薄插件实现范围 | 接入轨道 |
| :--- | :--- | :--- | :--- |
| **PostgreSQL 16 & 云 PG** | `SSLRequest` TLS + 云衍生库适配（RDS/PolarDB/Supabase/Neon/openGauss）+ `pg_stats`/`ctid` 范围分片 + 流式 `COPY BINARY/TEXT` + `pgoutput` v1/v2（二进制 OID 白名单）+ `BufferedCdcStream` | 微批多值 SQL + 大批 `COPY (FORMAT BINARY)`（`TEMP` / `UNLOGGED` 暂存表）+ 长尾类型强转 + `SingleTxnLedger` / `Prepared2Pc` | 原生 Safe Rust |
| **MySQL 8 / MariaDB / 云 MySQL** | `CLIENT_SSL` TLS + 自动识别 MariaDB 10–11 GTID / TiDB / OceanBase / PolarDB + `O(1)` 主键范围分片 + 阻塞长连接直写 Arrow Binlog Row v2 / GTID / Zstd + `BufferedCdcStream` | DDL 置事务外 + `ON DUPLICATE KEY UPDATE` / 局部列更新 / `DELETE` + 单事务账本或 `XA` 2PC | 原生 Safe Rust |
| **Kafka 3.9+ & Schema Registry** | 纯 Rust 线协议 + TLS + `SASL/PLAIN`/`SCRAM-SHA-256` + 4 压缩 + 5 类编解码 + Confluent/Redpanda/Karapace Schema Registry（纯 Rust Avro/Protobuf/JSON Schema） | 幂等/事务 `Produce`（缓冲复用 + Schema Registry 编码）+ `InFlightEpochFence` | 原生 Safe Rust |
| **Iceberg v2 / REST / Hive Files** | 本地盘 / 统一 S3·OSS·COS·R2·MinIO（IAM/IRSA/IMDSv2）+ REST Catalog（OAuth2/SigV4/vended creds：Glue/S3 Tables/Polaris/Lakekeeper/Nessie/Unity）+ Hive Parquet/JSONL/CSV | 4 路并行流式 Parquet & Equality Delete 写入上传 + CAS 提交 + 有界内存 `C4` 合并器 + Hive 分区 `files` 写出 | 原生 Safe Rust |
| **StarRocks / Doris** | 并行分片 `OlapSource`（TLS） | 多 FE HA + `DESCRIBE` 反射 + 动态日期分区 + Keep-Alive HTTP/HTTPS 2PC `__op` 直写 | 原生 Safe Rust |
| **ClickHouse 24+** | HTTPS 键集分片 `ClickHouseSource`（`ArrowStream`） | `prepare_epoch` 预编码 + 4 路并行 `ArrowStream` POST + Z-set `+1/-1` 直映 `CollapsingMergeTree` `Sign` + 去重令牌 | 原生 Safe Rust |
| **Elasticsearch / OpenSearch** | PIT / `search_after` 切片批读源（`watermark_field`、Basic/ApiKey/Bearer/SigV4 `es`/`aoss`） | 并发 HTTPS `_bulk` NDJSON（确定性 `_id`、`+1`/`-1` 增删改、`429` 局部重试） | 原生 Safe Rust |
| **Redis / Valkey** | 同步流水线 RESP2/RESP3 TCP+`rustls` + Cluster CRC16（`SCAN` 快照 + Redis Streams `XREAD` CDC） | 流水线 `HASH` / `JSON` 字符串 / `XADD` Stream（`-1` 转 `DEL`、模板键名、TTL） | 原生 Safe Rust |
| **NATS JetStream** | 同步 TCP+`rustls` JetStream Pull 源（`durable_consumer`、`ack_wait_ms`） | `Nats-Msg-Id` 幂等去重 JetStream 发布 | 原生 Safe Rust |
| **Google BigQuery** | 纯 HTTPS REST（`tabledata.list` 并发偏移与 `watermark_column` 查询分页；RS256 SA JWT / GCE / Bearer；零 gRPC） | 免费 Parquet / NDJSON Load Job（`jobId` 去重 + 暂存表 `MERGE INTO`）或 `streaming_insert`（仅追加） | 原生 Safe Rust |
| **Snowflake** | 纯 HTTPS SQL REST API v2（`watermark_column` 分片读；Key-Pair RS256 JWT；零 gRPC） | `direct_sql` 或高吞吐 `external_s3_stage` Parquet `COPY INTO` / `MERGE INTO`（`requestId` 去重） | 原生 Safe Rust |
| **HTTP / Webhook Bulk** | — | 并发连接池 HTTPS `POST`/`PUT`（`json_array`/`ndjson`/`cdc_json`、HMAC-SHA256、`Idempotency-Key`、退避重试） | 原生 Safe Rust |
| **MongoDB 7** | 独立 `deltaring-mongo-sidecar`（官方 `mongodb = "=3.6.0"` + `bson 3.1` + TLS + `--doctor`） | 幂等有序 `bulkWrite(ReplaceOne/UpdateOne/DeleteOne)` + `InFlightEpochFence` | 独立 IPC Sidecar |
| **Oracle / SQL Server** | 离线走 `AdbcDialectSource + RdbmsDialect`（默认子进程隔离 + 分块 LOB）；CDC 走 `IpcSidecarBridge` | `AdbcDialectSink + RdbmsDialect`（`MERGE INTO` / `DELETE` / 暂存表） | ADBC + Sidecar |
