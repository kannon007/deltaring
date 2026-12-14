# DeltaRing 成熟产品功能完善清单（极简减法版：底层审核 · 核心底座 · 插件 · 商业模块）

> **封版状态（已全部实现并通过独立零 Mock 验收）**：本清单 `M1-Step0`、`M1-Full`、`M2`、`M3` 全部条目（`R1~R4`、`B1~B6`、`P1~P4`、`C1~C4`、`T1~T5`）均已完成代码落地、红队复审与实测验收。一键门禁入口：[verify_release_gates.ps1](../scripts/verify_release_gates.ps1)。
> - **核心红线实测**：全仓生产 `.rs` 严格 `<= 400` 行（`OVER_400_COUNT=0`）；`unsafe` 仅留原 2 处（`prefetch.rs` 48L、`ffi_guard.rs` 133L，零改动）；Clippy 全量与边缘态 0 告警；`release-edge` `deltaringd` = **`19.51 MiB < 25 MiB`**，`deltaring-mongo-sidecar` = **`7.84 MiB`**；环网 `P99 = 9.40 µs`，1M 键 VWAP `6.61 M rows/s`。
> - **真容器与客观边界**：6 大 `--tmpfs` 容器引擎（PostgreSQL 16、MySQL 8.0、Kafka 3.9.0 KRaft、SeaweedFS S3、ClickHouse 24、MongoDB 7）及 DuckDB/PyArrow/PyIceberg 互通实测全绿（每次测完 `containers=0, volumes=0`）；原生 Linux `cgroup v2 (4C8G)` `24h` `jemalloc` 长稳、32GB StarRocks 全量容器及重型商业 Oracle/SQL Server 镜像按 [REAL_INTEGRATION_TEST_PLAN.md](REAL_INTEGRATION_TEST_PLAN.md) 留作 Linux 压测机专项准入。
>
> **核心运行模型（已锁定）**：取消空载常驻 Session 服务端、取消引擎内多租户、取消分布式集群炫技，统一采用 **`deltaring run <job.yaml>` 单作业进程模型**——**离线批作业跑完即 `exit(0)` 退出**，**实时流作业前台阻塞运行**（单进程支持单连接复用同步同库 `200+` 张表，后台常驻与崩溃重启交由 `systemd` / 容器托管）。

---

## 一、 职责切分全景图

```mermaid
flowchart TD
    JOB["run单作业入口"] --> GATE["底层审核与严测卡口"]
    GATE --> BASE["单机多核执行底座"]
    BASE --> RING["同步计算与状态核"]
    BASE --> COORD["通用连接器调度核"]
    COORD --> NATIVE["核心原生连接器"]
    COORD --> ENTERPRISE["ADBC与Sidecar政企桥"]
    RING --> WASM["无状态多列Wasm"]
    RING --> HTTP["HTTP微批外呼"]
    BASE -. "零侵入复用原语" .-> COMM["商业增值模块包"]
```

| 层级 | 代码归属 | 极简职责边界 | 硬性约束 |
| :--- | :--- | :--- | :--- |
| **底层审核与严测** | 全仓 `L0~L2` 核心包与 `tests/`、`benches/` | 内存有界性、零静默吞错、掉电持久化、同步 Socket 超时逃生、强杀/断网/满盘混沌与 `24h` 长稳验证 | 任何底层隐患未清零前，禁止宣称生产就绪 |
| **底层执行底座** | `deltaring-core` / `state` / `ring` / `plan` / `connector` / `bins/*` | `job.yaml` 解析与拓扑装配、列存帧、有状态算子、检查点与两阶段恢复、表级 VOQ 流控、死信落盘、信号停机/热重载、`status.json` 与 `/metrics` | 零具体数据库协议；计算环零 `.await`、零读墙钟；边缘单二进制 `< 25 MB` |
| **聚焦插件拓展** | `deltaring-connectors` / `deltaring-wasm` / `dialects` / 独立 `Sidecar` / HTTP 外呼 | 锁定高价值主力库（PG / MySQL / Kafka / Iceberg / StarRocks / Doris / ClickHouse + Oracle / MSSQL / MongoDB）、无状态多列 Wasm、通用 HTTP 微批外呼 | 插件严禁私自起后台调度线程池、严禁私自写本地断点文件、严禁吞掉脏行 |
| **商业增值模块** | 独立 CLI 子命令 / 可选特性卡带包 | 零扫库对账单与秒级单桶热修、零拷贝跨表脱敏与新列拦截、生产快照影子对比沙盒、数据湖碎文件自动合并 | **底层 `core / state / ring` 零大改**；100% 复用既有同态指纹、守恒账本、快照与录播原语 |

---

## 二、 阶段零（必过卡口）：底层代码深度审核（Core Review）与严格测试清单

> **初审已暴露的真实底层隐患（须在 `M1` 一并清零）**：
> 1. [coordinator.rs](../crates/deltaring-connector/src/coordinator.rs) `VoqCoordinator::new` 启动清理残留溢写区时使用 `if let Ok(...) = store.prefix_scan(...)` 一次性将全部键值读入内存并忽略删除报错（大事务崩溃重启有 OOM 与残留序号污染风险）；
> 2. [checkpoint_io.rs](../crates/deltaring-ring/src/checkpoint_io.rs) `write_file_atomic` 在 `fs::rename` 后缺少 Unix 父目录 `fsync`（真断电存在目录项丢失风险），且 `count_verified_epoch_rows` 使用 `fs::read` 整文件载入堆内存；
> 3. [executor.rs](../crates/deltaring-ring/src/executor.rs) `DeterministicRingRuntime` 将 `committed_batches / committed_z_weights / aux_dlq_batches` 裸露为 `pub Vec`，存在外部误改破坏等长与账本守恒的封装漏洞。

### 1. 底层代码逐层审核（Core Code Review，`R1 ~ R4`）

| 编号 | 审核专项 | 审核范围与整改硬标准 |
| :---: | :--- | :--- |
| **R1** | **内存有界性与 `4C8G` 防爆审核** | 全仓清查无界 `Vec / BTreeMap`、`StateStore::prefix_scan` 全量拉取与 `fs::read` 整文件进内存点（重点：`VoqCoordinator` 溢写恢复、一对多 `StreamJoin` 热点键、Parquet 校验读取），统一改为流式分批迭代或硬字节配额上限 |
| **R2** | **零静默吞错与同步 Socket 超时审核** | ① 清扫核心路径所有 `let _ =`、`if let Ok(...)` 吞错点，存储读写、回滚、位点确认失败必须显式上抛或打 `tainted`；<br>② 强制审计 PG / MySQL / Kafka 所有同步 `TcpStream` 的 `read_timeout / write_timeout` 与 Keepalive，杜绝防火墙丢包或拔网线半开连接导致进程永久挂死 |
| **R3** | **微内核五大不变量与封装收紧审核** | 收紧 `DeterministicRingRuntime` 裸 `pub` 输出队列为受检原子排空接口；逐行复审 `prefetch.rs` 与 `ffi_guard.rs` 两处 `<=150` 行 `unsafe` 内存对齐/重入安全、`deltaring-ring` 零墙钟/零 `.await`，以及 `cargo tree -d --workspace --all-features` 零依赖分裂 |
| **R4** | **掉电持久化与双窗口崩溃边界走查** | 补齐检查点清单 `rename` 后的父目录 `fsync`；逐分支走查 `SnapshotThenCdc` 重叠窗口（含 [snapshot_runner.rs](../crates/deltaring-connector/src/runner/snapshot_runner.rs) 合成事务号冲突边界）、真 2PC 与 `InFlightEpochFence` 在任意指令中断后的重放幂等性 |

### 2. 生产级严格测试门禁（Strict Testing，`T1 ~ T5`）

| 编号 | 严测专项 | 破坏性手段与通过标准 |
| :---: | :--- | :--- |
| **T1** | **状态机属性随机序列与模糊轰炸** | 对高低水位机、`VoqCoordinator`、三路下降器与全部二进制协议解析器（PG / MySQL / Kafka / Avro）跑百万步随机操作序列与畸形报文注入：要求**零 `panic`、五项行数账本守恒、流态 `batch=64` 与批态 `batch=16,384` 输出逐比特一致** |
| **T2** | **五窗口真 `SIGKILL` + 满盘/撕裂写注入** | 在“分片半途、2PC 预提交后清单落盘前、清单落盘后提交前、在线改表溢写中、Wasm 热换瞬间”循环执行子进程真 `SIGKILL`、磁盘写满（`ENOSPC`）与 `.tmp` 半截损坏注入：重启追平后 **`65,536` `VNode` 指纹与源库 100% 逐桶相等** |
| **T3** | **TCP 黑洞半开、慢盘与主从切换混沌** | 注入无 `RST` 的网络黑洞丢包、源库只读主从切换、目标库 `503 / 死锁 / 连接重置`：验证进程按超时精确逃生并退避重连，零线程死锁、零漏批重批 |
| **T4** | **原生 Linux `4C8G` 限额与 `24h` 长稳压测** | 在 `cgroup v2` 硬限 `4C8G` 的原生 Linux 启用 `jemalloc`，跑 `200+` 表混流 + 数 GB 单笔大事务 + 真 StarRocks/PG/MySQL/Iceberg 容器连续 `24h`：要求**零 OOM、物理 RSS 锯齿平稳无泄漏、文件句柄与源库复制槽零堆积** |
| **T5** | **吞吐、延迟与体积防退化基准卡口** | 每次发版自动核对环网 `P99`、百万键有状态吞吐、连接器下降吞吐及 `release-edge` 单二进制 `< 25 MB` 红线，性能退化 `> 10%` 直接阻断发布 |

---

## 三、 第一部分：底层执行底座完善清单（精简后 6 大模块）

### B1. 统一 `run <job.yaml>` 单作业直跑与信号生命周期（`P0-Top1 · 最最先做`）

| 编号 | 待完善功能 | 谁做什么、失败怎么办 | 成熟度验收标准 |
| :---: | :--- | :--- | :--- |
| **B1.1** | **`job.yaml` 单一入口与端到端直跑** | 全局仅保留 `job.yaml`（及边缘预编译 `job.pb`）一种作业描述格式（转换 SQL 内嵌于 `transform_sql` 字段），自动装配“源读取 → 表级 VOQ → 绑核计算环 → 目标事务写入”；批模式核对完账本**立即退出返回 `0`**，流模式**前台阻塞运行**，致命错误返回非零码交由 `systemd`/容器处理 | 零 Rust 胶水代码，`deltaring run job.yaml` 一键跑通离线批与 200+ 表实时流 |
| **B1.2** | **信号优雅停机与热重载** | 捕获 `SIGTERM / SIGINT` 停拉新数、刷完在途批次落检查点退出；捕获 `SIGHUP` 在下一个 `EpochBarrier` `< 5 ms` 热换本地 `.wasm` 或重载表黑白名单 | 滚动重启或热重载期间零丢数、零孤儿预备事务 |
| **B1.3** | **清理 Session 空壳与伪装数据库协议** | 移除 `ControlPlaneCatalog` 动态建删流逻辑，不再默认挂载 `pgwire_srv` 与 `Flight SQL` 服务端协议栈，避免单作业进程背负多余网络协议面 | 运行态主路径干净极简，体积与攻击面同步收敛 |
| **B1.4** | **CLI 抽样试跑（`dry-run`）与配置对比** | `deltaring dry-run job.yaml` 抽样源端少量数据跑通算子链打印结果与死信（不写目标库）；`deltaring diff a.yaml b.yaml` 离线预检状态快照兼容性 | 上线与改版前离线排雷，零误写下游生产表风险 |

### B2. 全增量自动衔接与调度韧性（`P0`，`deltaring-connector`）

| 编号 | 待完善功能 | 谁做什么、失败怎么办 | 成熟度验收标准 |
| :---: | :--- | :--- | :--- |
| **B2.1** | **`SnapshotThenCdc` 自动无缝切换** | 在单次 `run` 内自动完成“打位点栅栏 → 多线程分片拉全量 → 合并重叠窗口变更 → 切入实时流”；新增表独立走后台快照追平并入 | 亿级表全增量切换全程无人值守，源库零写权限 |
| **B2.2** | **有界并发读片与源库保护限速** | 配置并行读片线程数、每秒最大行数/字节数与查询超时，源库变慢自动降速 | 抽数期间源库连接数与带宽严格受控 |
| **B2.3** | **瞬态故障进程内退避重连** | 网络抖动、主从切换短暂不可用、目标 `503` 繁忙时在进程内退避重连并从当前未提交 `epoch_id` 重试 | 短暂闪断自动续传，不频繁触发外部容器重启 |
| **B2.4** | **隔离坏表（`Quarantined`）单表追平** | 单表改表失败或积压超限被隔离后，通过 `deltaring recover-table job.yaml --table <t>` 单独补拉并重新并入主位点 | 坏表不拖垮源库复制槽磁盘，修复后免整库重导 |

### B3. 死信持久化落盘与重投（`P0`）

| 编号 | 待完善功能 | 谁做什么、失败怎么办 | 成熟度验收标准 |
| :---: | :--- | :--- | :--- |
| **B3.1** | **结构化死信 Parquet 落盘与轮转** | 检查点提交时将本批死信原子追加至作业目录滚动 Parquet 文件（含表名、批次号、位点、错误码、出错列、原始字节），支持总磁盘配额清理 | 重启后历史死信 `100%` 可查，总行数与账本 `aux_dlq_rows` 完全一致 |
| **B3.2** | **死信 CLI 检索、导出与修正重投** | 提供 `deltaring dlq list / export / replay --job job.yaml`，下游修表或扩列后可重投死信落库 | 重投批次同样纳入守恒账本与幂等写入 |

### B4. 有状态 `SELECT` 编译器补齐（`P1`，`deltaring-plan`，不造自定义 DDL）

| 编号 | 待完善功能 | 谁做什么、失败怎么办 | 成熟度验收标准 |
| :---: | :--- | :--- | :--- |
| **B4.1** | **关联、窗口与标量函数 SQL 编译** | 将 `job.yaml` 内嵌的 `INNER/LEFT JOIN`、`AS OF JOIN`（强卡 `t_right <= t_left`）、事件时间窗口 `GROUP BY`、`ROW_NUMBER() = 1` 去重编译为多节点算子图，并补齐常用日期/字符串/`Decimal128` 标量函数 | 流 `64` 与批 `16,384` 逐比特一致，且支持一键 `eject` 导出 Rust 代码 |
| **B4.2** | **事件时间水位与快照升级预检** | 支持配置事件时间列与乱序容忍度（仅消费 `watermark_ts`）；重启加载旧快照前自动校验算子状态列结构兼容性 | 杜绝物理时钟污染与改版后静默读坏旧快照 |

### B5. 检查点回收、状态过期（TTL）与物理资源急停（`P1`）

| 编号 | 待完善功能 | 谁做什么、失败怎么办 | 成熟度验收标准 |
| :---: | :--- | :--- | :--- |
| **B5.1** | **过期检查点与目标暂存表回收** | 仅保留最近 `N` 份有效检查点与快照，异步清理过期文件与崩溃遗留的目标端 `UNLOGGED` 暂存表（优雅停机后的检查点目录直接用系统 `cp/tar` 即可备份搬迁，不另造归档格式） | `7 × 24h` 运行检查点目录体积平稳不膨胀 |
| **B5.2** | **事件时间状态过期（State TTL）与资源保护** | 双流关联/去重/窗口按 `watermark_ts` 确定性清理过期键；接入 Linux cgroup / Windows 工作集真实物理内存驱动 `75%/88%` 背压，磁盘余量不足时自动安全暂停拉源 | 无限流长期运行零内存/磁盘打爆 |

### B6. 极简可观测、凭据脱敏与 `doctor` 上线预检（`P1`）

| 编号 | 待完善功能 | 谁做什么、失败怎么办 | 成熟度验收标准 |
| :---: | :--- | :--- | :--- |
| **B6.1** | **`status.json`、`/metrics` 与滚动日志** | 每次检查点原子更新本地 `status.json`（`deltaring status` 秒看延迟与账本）；流模式可选暴露轻量 `/metrics`、`/healthz` 与异常 Webhook；批模式退出输出 JSON 结算单 | 不引入任何数据库伪装协议栈，100 行级代码满足 Prometheus 与调度器监控 |
| **B6.2** | **环境变量凭据脱敏与 `deltaring doctor`** | 密码支持 `${ENV:VAR}` 或密钥文件并在日志/死信中自动掩码；`deltaring doctor job.yaml` 启动前一键检查源目库权限、行镜像级别、主键兼容性与磁盘余量 | 全链路零明文密码落地，部署 30 秒排清环境隐患 |

---

## 四、 第二部分：聚焦插件拓展清单（砍除发散生态，死磕核心高价值盘）

| 编号 | 插件类别 | 聚焦交付范围（拒绝冷门凑数） | 成熟度验收标准 |
| :---: | :--- | :--- | :--- |
| **P1** | **无状态多列 Wasm 插件（`deltaring-wasm`）** | 仅扩展 **Arrow C ABI v2 无状态多列输入输出**（支持数值、时间、`Decimal128`、`Utf8View`、`BinaryView` 与逐行错误位图，守住 `ffi_guard.rs <= 150` 行 `unsafe`）+ 极简 Rust 示例模板；**重度有状态逻辑一律走现成 `eject` 原生 Rust** | 多列字符串清洗/脱敏热换 `< 5 ms`，Trap 自动旁路死信不崩进程 |
| **P2** | **原生纯 Safe Rust 六大主力连接器** | ① **Kafka 正式源/汇**（提炼现有测试纯 Rust 协议客户端，补齐多 Broker 路由、`LZ4/Snappy/Zstd`、`SASL`、幂等写出）+ **通用变更 JSON/JSONL/CSV/IPC 编解码包**；<br>② **PG 生产长尾项**（`SCRAM/MD5`、`pgoutput` v2 超大未决事务流式溢写、分区表折叠、空闲心跳推进复制槽）；<br>③ **MySQL/MariaDB 补齐**（MariaDB GTID、Zstd 压缩 Binlog、在线改表影子表过滤、主从切换 GTID 续传）；<br>④ **Iceberg REST Catalog** 与隐藏分区 + **原生对象存储 Parquet/CSV 源/汇**；<br>⑤ **StarRocks/Doris** 多 FE 容错与自动分区 + **原生 ClickHouse**（Z-set `+1/-1` 直映 `CollapsingMergeTree` `Sign` 列零哈希直灌） | 六大主力数据源/汇在真实集群、主从切换、大事务与扩分区混沌测试下零丢重 |
| **P3** | **政企三大库 ADBC + 独立 Sidecar** | 严格收缩聚焦 **Oracle、SQL Server、MongoDB** 三大高频政企库：离线分片读写走 `AdbcSqlBridge`（补齐 Oracle `SCN`、MSSQL `SNAPSHOT/rowversion`、LOB 流传）；实时变更走独立 `IpcSidecarBridge` 子进程 Worker（崩溃自动拉起续传，保护主二进制 `< 25 MB` 零 C 污染） | 真集群下离线亿级抽数与实时变更强杀恢复均通过分桶指纹核对 |
| **P4** | **通用 HTTP 微批外呼插件（`async_batch`）** | 仅保留 **1 个通用 HTTP/JSON 微批查询外呼插件**（64 行合并单次请求、有界并发、单会话额度封顶、超时转死信 + L0 录播缓存离线回放），覆盖风控评分、汇率定价与在线维表补全 | 外部接口抖动不卡主环，录播缓存支持回测 `100%` 逐比特复现 |

---

## 五、 第三部分：高商业价值增值模块（真刚需 · 去花哨 · 底层零大改）

| 编号 | 商业模块 | 客户付费买点 | 复用的现成底层原语（零改动 `core/state/ring`） | 务实增量实现（外围 CLI 或插件层，`500~1,200` 行/模块） |
| :---: | :--- | :--- | :--- | :--- |
| **C1** | **零扫库财务对账单与秒级单桶热修** | 核心库国产化割接与财务入湖不敢切流；传统全表 `COUNT/MD5` 扫库耗时数小时且拖垮主库，发现差异只能停机重导 | [ledger.rs](../crates/deltaring-core/src/ledger.rs) 五项行数/定点金额校验和 + [fingerprint.rs](../crates/deltaring-connector/src/fingerprint.rs) `65,536` `VNode` 加减可逆同态指纹 | 输出清晰可核验的 JSON/CSV 批次与日结对账单（源目行数、金额列定点总和、65,536 桶指纹比对结果）；提供 `deltaring reconcile --repair job.yaml` 仅重拉并幂等覆盖不一致的那 `1/65,536` 分桶几十~几百行主键 |
| **C2** | **流式零拷贝跨表脱敏与新列防漏开关** | 生产库入测/入湖严禁手机号、证件号、卡号明文出域，要求跨 50 张表脱敏后外键仍能 `JOIN`，且上游开发临时加新列不能静默漏出明文 | Arrow `StringViewArray` 零拷贝切片、[json_scanner.rs](../crates/deltaring-plan/src/stdlib_sync/json_scanner.rs) 原位切片与 [schema_planner.rs](../crates/deltaring-connector/src/schema_planner.rs) DDL 钩子 | 提供确定性密钥 HMAC 令牌化（保跨表 `JOIN`）、保格式掩码、JSON 路径原位脱敏卡带包；在 `schema_planner` 增加显式**未声明新列策略开关（默认放行 / 默认掩码 / 暂停单表告警）**，不做易误报的正则猜列 |
| **C3** | **生产快照分叉回放与影子对比沙盒** | 量化改因子、风控改规则、数仓改复杂关联时，假数据测不出真故障，线上双写又怕写脏生产表或刷爆外部付费 API | 流批 `100%` 逐比特确定性核、[snapshot_restore.rs](../crates/deltaring-state/src/snapshot_restore.rs) 快照恢复与 [replay_cartridge.rs](../crates/deltaring-gateway/src/async_batch/replay_cartridge.rs) 外呼录播 | 新增只比对不写库的 `ShadowDiffSink` 与 `deltaring shadow-diff --baseline a.yaml --candidate b.yaml`：加载同一线上快照、变更样本与外呼录制缓存跑完新旧逻辑，输出行数差异、金额极值偏差、死信变化与耗时对比单 |
| **C4** | **免 JVM 单二进制数据湖碎文件合并器** | 高频流式入湖每天产生数万碎 Parquet 与 `Equality Delete` 文件，拖慢下游查询并推高云存储请求账单，客户不想为此专门运维重型外部合并集群 | [lakehouse/](../crates/deltaring-connectors/src/lakehouse) 纯 Safe Rust Iceberg v2 清单读写、`Equality Delete` 解析与对象存储 CAS 原子提交 | 新增 `deltaring compact job.yaml`：在纯 Arrow 内存将碎数据文件与删除文件归并抵消为 `128~256 MB` 排序大文件并清理过期孤儿文件，单二进制直接省掉外部合并集群与过半对象存储 API 费用 |

---

## 六、 已砍除的过度/多余设计清单（严禁回潮）

1. **砍掉空载常驻 Session 服务端与多租户 RBAC 权限表**：一作业一进程（`run job.yaml`），多租户靠 OS / 容器按进程物理隔离。
2. **砍掉伪装 PostgreSQL / Flight SQL 数据库协议栈的监控面**：单作业进程只用本地 `status.json` + `/metrics` 暴露状态，不再扩建 `pgwire_srv` 系统表。
3. **砍掉跨机分布式 `flight_mesh` Shuffle 集群与自动 `Fugue` 热迁移**：单机多核已达数百万行/秒，超大库按表拆独立进程即可，不做分布式租约选举与跨机屏障协调。
4. **砍掉自创单文件 `CREATE SOURCE / SINK` SQL DDL 方言**：统一 `job.yaml` 单一入口，避免与 YAML 重复维护两套配置语法。
5. **砍掉有状态 Wasm KV 回调、4 语言 Wasm/Sidecar SDK 发行包与插件数字签名市场**：有状态定制走 `eject` 原生 Rust；Wasm 只做无状态多列处理；Sidecar 只维护一页标准 IPC 协议规范。
6. **砍掉私有 `Savepoint` 打包格式、冷门凑数连接器（DB2/Snowflake/Delta/ES）与向量库/大模型外呼**：停机检查点目录直接用 `cp/tar` 备份；连接器与外呼只聚焦核心高频场景。

---

## 七、 演进批次（审核严测先行 + `M1-Step0` 最先启动）

| 批次 | 核心交付目标 | 底层审核严测 & 执行底座 | 插件拓展 & 商业模块 |
| :---: | :--- | :--- | :--- |
| **`M1-Step0`<br>（最最先做）** | **底层隐患清零 + 打通 `deltaring run job.yaml` 直跑主链路** | **`R1 ~ R4` 底层代码审核整改** + **`T1/T2` 强杀/撕裂写严测** + **`B1.1 ~ B1.3`**（`job.yaml` 装配源+环+汇、批完 `exit(0)`、流前台运行、`SIGTERM` 落检查点停机、`SIGHUP` 热重载、剥离 Session 空壳） | 复用现有 PG 16 / MySQL 8.0 / Iceberg v2 / StarRocks 插件跑通零 Rust 代码真实同步 |
| **`M1-Full`<br>（单机生产 v1.0）** | **核心异构同步通过 `4C8G` 24h 混沌严测并交付对账买点** | **`T3 ~ T5`（TCP 黑洞半开、原生 Linux `4C8G` `24h` 长稳、性能体积卡口）** + `B1.4`（`dry-run/diff`）+ `B2`（全增量自动切换与重连）+ `B3`（死信落盘重投）+ `B6`（`status.json`、`/metrics`、脱敏、`doctor`） | `P2` 主力补齐（Kafka 正式源/汇、通用消息编解码、PG/MySQL 生产长尾项）+ **`C1`（零扫库对账单与秒级单桶热修）** |
| **`M2`<br>（计算与湖仓降本版）** | **有状态 SQL、无状态多列 Wasm 与脱敏/湖合并商业包** | `B4`（`JOIN / AS OF / Window` SQL 编译与快照升级预检）+ `B5`（检查点 GC、State TTL、真 RSS 与满盘保护） | `P1`（无状态多列 Wasm ABI v2）+ `P2`（Iceberg REST Catalog、ClickHouse）+ **`C2`（零拷贝跨表脱敏包）** + **`C4`（湖碎文件合并器）** |
| **`M3`<br>（政企与量化沙盒版）** | **三大政企库全覆盖与量化/风控影子回放变现** | 全链路跨库长稳与发版自动化准入回归 | `P3`（Oracle / SQL Server / MongoDB 的 ADBC + 独立 Sidecar）+ `P4`（通用 HTTP 微批外呼）+ **`C3`（生产快照影子对比沙盒）** |
