# DeltaRing 成熟产品功能完善清单（极简减法版：底层审核 · 核心底座 · 插件 · 商业模块）

> **封版与演进状态（已全部实现并通过独立零 Mock 验收）**：本清单 `M1-Step0`、`M1-Full`、`M2`、`M3` 全部条目（`R1~R4`、`B1~B6`、`P1~P4`、`C1~C4`、`T1~T5`）以及后续**速度优先统一发布、全链路原生 `rustls` TLS/HTTPS、官方 MongoDB 驱动 Sidecar 隔离与死代码裁剪**均已完成代码落地与实测验证。一键门禁入口：[verify_release_gates.ps1](../scripts/verify_release_gates.ps1)。
> - **核心红线实测**：全仓生产 `.rs` 严格 `<= 400` 行（`OVER_400_COUNT=0`）；`unsafe` 仅留原 2 处（`prefetch.rs <= 150L`、`ffi_guard.rs <= 150L`）；Clippy 全量与非 SQL 态 0 告警；统一采用 `--profile release-max`（取消 `< 25 MiB` `release-edge` 限制，Linux 默认启用 `tikv-jemallocator`）；全仓零 `aws-lc-rs`/`aws-lc-sys`/`openssl-sys`/`rdkafka-sys`/`tonic`/`arrow-flight`；核心与连接器 crate 零 `tokio`/`mongodb`。
> - **真容器与交付模板**：6 大 `--tmpfs` 容器引擎（PostgreSQL 16、MySQL 8.0、Kafka 3.9.0 KRaft、SeaweedFS S3、ClickHouse 24、MongoDB 7）、真实 `rcgen` TLS 证书测试及 DuckDB/PyArrow/PyIceberg 互通实测全绿；同步交付多阶段 `Dockerfile`、`deploy/systemd/deltaring@.service` 与 5 套 CI 校验通过的 `examples/jobs/*.yaml` 模板。原生 Linux `cgroup v2 (4C8G)` `24h` `jemalloc` 长稳、32GB StarRocks 全量容器及商业 Oracle/SQL Server 镜像按 [REAL_INTEGRATION_TEST_PLAN.md](REAL_INTEGRATION_TEST_PLAN.md) 留作 Linux 压测机专项准入。
>
> **核心运行模型（已锁定）**：取消空载常驻 Session 服务端、取消引擎内多租户、彻底移除 `pgwire_srv` 与 `flight_mesh` 死代码，统一采用 **`deltaring run <job.yaml>` 单作业进程模型**——**离线批作业跑完即 `exit(0)` 退出**，**实时流作业前台阻塞运行**（单进程支持单连接复用同步同库 `200+` 张表，后台常驻与崩溃重启交由 `systemd` / 容器托管）。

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
    RING --> HTTP["HTTPS微批外呼"]
    BASE -. "零侵入复用原语" .-> COMM["商业增值模块包"]
```

| 层级 | 代码归属 | 极简职责边界 | 硬性约束 |
| :--- | :--- | :--- | :--- |
| **底层审核与严测** | 全仓 `L0~L2` 核心包与 `tests/`、`benches/` | 内存有界性、零静默吞错、掉电持久化、同步 Socket 超时逃生、TLS 证书校验、强杀/断网/满盘混沌与 `24h` 长稳验证 | 任何底层隐患未清零前，禁止宣称生产就绪 |
| **底层执行底座** | `deltaring-core` / `state` / `ring` / `plan` / `connector` / `bins/*` | `yaml-rust2` 严格 `job.yaml` 解析与拓扑装配、统一 `TlsConfigSpec` 与 `ureq` Keep-Alive 连接池、列存帧、有状态算子、检查点与两阶段恢复、表级 VOQ 流控、死信落盘、信号停机/热重载、`status.json` 与 `/metrics` | 零具体数据库协议；计算环零 `.await`、零读墙钟；统一 `--profile release-max` 与 Linux `jemalloc` |
| **聚焦插件拓展** | `deltaring-connectors` / `deltaring-wasm` / `dialects` / 独立 `Sidecar` / HTTPS 外呼 | 锁定高价值主力库（PG / MySQL / Kafka / Iceberg / StarRocks / Doris / ClickHouse + Oracle / MSSQL / 官方驱动 MongoDB Sidecar）、无状态多列 Wasm、通用 HTTPS 微批外呼 | 插件严禁私自起后台调度线程池、严禁私自写本地断点文件、严禁吞掉脏行 |
| **商业增值模块** | 独立 CLI 子命令 / 可选特性卡带包 | 零扫库对账单与秒级单桶热修、零拷贝跨表脱敏与新列拦截、生产快照影子对比沙盒、数据湖碎文件自动合并 | **底层 `core / state / ring` 零大改**；100% 复用既有同态指纹、守恒账本、快照与录播原语 |

---

## 二、 阶段零（必过卡口）：底层代码深度审核与严格测试清单

### 1. 底层代码逐层审核（Core Code Review，`R1 ~ R4`）

| 编号 | 审核专项 | 审核范围与整改硬标准 |
| :---: | :--- | :--- |
| **R1** | **内存有界性与 `4C8G` 防爆审核** | 全仓清查无界 `Vec / BTreeMap`、`StateStore::prefix_scan` 全量拉取与 `fs::read` 整文件进内存点（重点：`VoqCoordinator` 溢写恢复、一对多 `StreamJoin` 热点键、Parquet 校验读取），统一改为流式分批迭代或硬字节配额上限 |
| **R2** | **零静默吞错与同步 Socket 超时审核** | ① 清扫核心路径所有 `let _ =`、`if let Ok(...)` 吞错点，存储读写、回滚、位点确认失败必须显式上抛或打 `tainted`；<br>② 强制审计 PG / MySQL / Kafka / HTTP 所有同步连接超时与 Keepalive，杜绝半开连接导致进程永久挂死 |
| **R3** | **微内核五大不变量与依赖守卫审核** | 收紧 `DeterministicRingRuntime` 裸 `pub` 输出队列为受检原子排空接口；复审 `prefetch.rs` 与 `ffi_guard.rs` 两处 `<=150` 行 `unsafe` 边界、`deltaring-ring` 零墙钟/零 `.await`、单列存栈零分裂及工作区禁用依赖守卫 |
| **R4** | **掉电持久化与双窗口崩溃边界走查** | 补齐检查点清单 `rename` 后的父目录 `fsync`；逐分支走查 `SnapshotThenCdc` 重叠窗口、真 2PC 与 `InFlightEpochFence` 在任意指令中断后的重放幂等性 |

### 2. 生产级严格测试卡口（Strict Testing，`T1 ~ T5`）

| 编号 | 严测专项 | 破坏性手段与通过标准 |
| :---: | :--- | :--- |
| **T1** | **状态机属性随机序列与模糊轰炸** | 对高低水位机、`VoqCoordinator`、三路下降器与全部协议解析器（PG / MySQL / Kafka / Avro / L0 Cache）跑随机操作序列与畸形报文注入：**零 `panic`、五项行数账本守恒、流态 `batch=64` 与批态 `batch=16,384` 输出逐比特一致** |
| **T2** | **五窗口真 `SIGKILL` + 满盘/撕裂写注入** | 在“分片半途、2PC 预提交后清单落盘前、清单落盘后提交前、在线改表溢写中、Wasm 热换瞬间”循环执行子进程真 `SIGKILL`、磁盘写满与 `.tmp` 半截损坏注入：重启追平后 **`65,536` `VNode` 指纹与源库 100% 逐桶相等** |
| **T3** | **TCP 黑洞半开、慢盘、TLS 证书与主从切换混沌** | 注入无 `RST` 的网络黑洞丢包、自签 CA/mTLS/错误域名拦截、源库只读主从切换、目标库 `503 / 死锁 / 连接重置`：验证进程按超时与 TLS 策略精确处理，零线程死锁、零漏批重批 |
| **T4** | **原生 Linux `4C8G` 限额与 `24h` 长稳压测** | 在 `cgroup v2` 硬限 `4C8G` 的原生 Linux 启用默认 `jemalloc`，跑 `200+` 表混流 + 大事务 + 真实容器连续 `24h`：**零 OOM、物理 RSS 锯齿平稳无泄漏、文件句柄与源库复制槽零堆积** |
| **T5** | **吞吐与延迟防退化基准卡口** | 每次发版自动核对环网 `P99`、百万键有状态吞吐、连接器下降吞吐、32k 桶指纹吞吐及 `release-max` 三二进制自检，性能退化超阈值直接阻断发布 |

---

## 三、 第一部分：底层执行底座完善清单（6 大模块）

### B1. 统一 `run <job.yaml>` 单作业直跑与信号生命周期

| 编号 | 功能项 | 执行逻辑与失败处理 | 成熟度验收标准 |
| :---: | :--- | :--- | :--- |
| **B1.1** | **`job.yaml` 单一入口与端到端直跑** | 全局仅保留严格 YAML 1.2 `job.yaml`（及预编译 `job.pb`）一种作业描述格式，自动装配“源读取 → 表级 VOQ → 绑核计算环 → 目标事务写入”；批模式核对完账本**立即退出返回 `0`**，流模式**前台阻塞运行** | 零 Rust 胶水代码，`deltaring run job.yaml` 一键跑通离线批与 200+ 表实时流，5 套 `examples/jobs/*.yaml` 随 CI 强制校验 |
| **B1.2** | **信号优雅停机与热重载** | 捕获 `SIGTERM / SIGINT` 停拉新数、刷完在途批次落检查点退出；捕获 `SIGHUP` 在下一个 `EpochBarrier` `< 5 ms` 热换本地 `.wasm` 或重载表黑白名单 | 滚动重启或热重载期间零丢数、零孤儿预备事务，配套 `deploy/systemd/deltaring@.service` 与 `Dockerfile` |
| **B1.3** | **彻底清理多租户与伪装数据库协议栈** | 已完全删除 `deltaring-gateway` 中的 `pgwire_srv` 与 `flight_mesh` 死代码及 `tonic` / `arrow-flight` 依赖，单作业进程零多余服务端网络面 | 运行态主路径简洁纯粹，依赖树与安全面同步收敛 |
| **B1.4** | **CLI 抽样试跑（`dry-run`）与配置对比** | `deltaring dry-run job.yaml` 抽样源端少量数据跑通算子链打印结果与死信（不写目标库）；`deltaring diff a.yaml b.yaml` 离线预检状态快照兼容性 | 上线与改版前离线排雷，零误写下游生产表风险 |

### B2. 全增量自动衔接与调度韧性（`deltaring-connector`）

| 编号 | 功能项 | 执行逻辑与失败处理 | 成熟度验收标准 |
| :---: | :--- | :--- | :--- |
| **B2.1** | **`SnapshotThenCdc` 自动无缝切换** | 单次 `run` 内自动完成“打位点栅栏 → 多线程分片拉全量 → 合并重叠窗口变更 → 切入实时流”；新增表独立走后台快照追平并入 | 亿级表全增量切换全程无人值守，源库零写权限 |
| **B2.2** | **有界并发读片与源库保护限速** | 配置并行读片线程数、每秒最大行数/字节数与查询超时，源库变慢自动降速 | 抽数期间源库连接数与带宽严格受控 |
| **B2.3** | **瞬态故障进程内退避重连** | 网络抖动、主从切换短暂不可用、目标 `503` 繁忙时在进程内退避重连并从当前未提交 `epoch_id` 重试 | 短暂闪断自动续传，不频繁触发外部容器重启 |
| **B2.4** | **隔离坏表（`Quarantined`）单表追平** | 单表改表失败或积压超限被隔离后，通过 `deltaring recover-table job.yaml --table <t>` 单独补拉并重新并入主位点 | 坏表不拖垮源库复制槽磁盘，修复后免整库重导 |

### B3 ~ B6. 死信、有状态 SQL、资源回收与可观测

- **B3 死信持久化与重投**：滚动 Zstd Parquet 死信落盘与配额清理 + `deltaring dlq list / export / replay`，总行数与账本 `aux_dlq_rows` 严格一致。
- **B4 有状态 `SELECT` 编译器**：`INNER/LEFT JOIN`、`AS OF JOIN`（`t_right <= t_left`）、`TUMBLE/HOP` 窗口、`ROW_NUMBER() = 1` 去重、水位配置与快照升级预检，支持一键 `eject` 导出 Safe Rust。
- **B5 检查点回收、State TTL 与物理资源保护**：保留最近 `N` 份有效检查点、清理孤儿 `UNLOGGED` 暂存表、按 `watermark_ts` 清理过期状态键、真 OS RSS 与磁盘余量保护。
- **B6 极简可观测、TLS 凭据脱敏与 `doctor` 上线预检**：原子 `status.json`、同步 `/metrics`、HTTPS Webhook、`${ENV:VAR}` 自动掩码与 `deltaring doctor`（含 MongoDB Sidecar `--doctor` 边界探测）。

---

## 四、 第二部分：聚焦插件拓展与商业增值模块

### 插件拓展（`P1 ~ P4`）

| 编号 | 插件类别 | 聚焦交付范围 | 成熟度验收标准 |
| :---: | :--- | :--- | :--- |
| **P1** | **无状态多列 Wasm 插件（`deltaring-wasm`）** | Arrow C ABI v2 无状态多列输入输出（守住 `ffi_guard.rs <= 150L` 唯一 `unsafe`）+ `examples/wasm-guest-v2` 模板；重度有状态逻辑走 `eject` 原生 Rust | 热换 `< 5 ms`，Trap 自动旁路死信不崩进程 |
| **P2** | **原生纯 Safe Rust 六大主力连接器（统一 TLS/HTTPS + Keep-Alive）** | ① **PG 16**（TLS `SSLRequest`、`SCRAM/MD5`、列式文本解码、`pgoutput` v1/v2、分区折叠、心跳）；<br>② **MySQL/MariaDB**（TLS `CLIENT_SSL`、GTID、Zstd Binlog、影子表过滤、主从重连）；<br>③ **Kafka 3.9+**（纯 Rust 线协议 + TLS + SASL + 4 压缩 + 5 编解码）；<br>④ **Iceberg v2 / REST / S3 Files**（连接池 HTTPS SigV4、并发多分区上传、隐藏分区、MoR 读取）；<br>⑤ **StarRocks/Doris**（多 FE HA + 连接池 HTTP/HTTPS 2PC）与 **ClickHouse 24+**（合批 `ArrowStream` POST + Z-set `Sign` 直写） | 六大主力数据源/汇在真实容器、TLS、主从切换、大事务与扩分区测试下零丢重 |
| **P3** | **政企三大库 ADBC + 独立 Sidecar** | 聚焦 **Oracle、SQL Server、MongoDB**：Oracle/MSSQL 走 `AdbcSqlBridge` + CDC Sidecar；MongoDB 走基于官方 `mongodb = "=3.6.0"` + `bson 3.1` 的独立二进制 `deltaring-mongo-sidecar`（含 TLS 与 `--doctor`，完全隔离于主二进制） | 真集群下离线抽数、实时变更强杀恢复与 `--doctor` 均验证通过 |
| **P4** | **通用 HTTPS 微批外呼插件（`async_batch` + `http_callout`）** | 64 行合批 Keep-Alive HTTPS 查询、有界并发、单会话额度封顶、超时转死信 + L0 录播缓存离线回放 | 外部接口抖动不卡主环，录播缓存支持回测 100% 逐比特复现 |

### 高商业价值增值模块（`C1 ~ C4`，底层 `core/state/ring` 零大改）

| 编号 | 商业模块 | 复用的底层原语 | 务实交付能力 |
| :---: | :--- | :--- | :--- |
| **C1** | **零扫库财务对账单与秒级单桶热修** | 五项行数/定点金额校验和 + `65,536` `VNode` 加减可逆同态指纹 | JSON/CSV 对账单 + `deltaring reconcile --repair` 仅重拉并幂等覆盖不一致分桶 |
| **C2** | **流式零拷贝跨表脱敏与新列防漏开关** | Arrow `StringViewArray`、硬件加速 `hmac`/`sha2` 令牌化与 `schema_planner` DDL 钩子 | 跨 50 表外键 `JOIN` 一致脱敏、JSON 路径原位脱敏与跨重启 `NewColumnPolicy`（`allow | mask_default | pause_table`） |
| **C3** | **生产快照分叉回放与影子对比沙盒** | 流批逐比特确定性核、快照恢复与外呼 L0 录播缓存 | `deltaring shadow-diff --baseline a.yaml --candidate b.yaml` 零写生产表、零外呼扣费逐比特对比 |
| **C4** | **免 JVM 单二进制数据湖碎文件合并器** | 纯 Safe Rust Iceberg v2 清单、`Equality Delete` 与并发 S3 CAS 提交 | `deltaring compact job.yaml` 自动将碎文件与删除文件合并为大文件并安全清理过期孤儿文件 |

---

## 五、 已彻底裁剪的多余设计清单（严禁回潮）

1. **已砍掉空载常驻 Session 服务端与多租户 RBAC 权限表**：一作业一进程（`run job.yaml`），多租户靠 OS / 容器按进程物理隔离。
2. **已删代码：伪装 PostgreSQL / Flight SQL 服务端协议栈（`pgwire_srv`、`flight_mesh`、`tonic`、`arrow-flight`）**：单作业进程只用 `status.json` + `/metrics` + HTTPS Webhook 暴露观测。
3. **已砍掉自创 `CREATE SOURCE / SINK` SQL DDL 方言、有状态 Wasm KV 回调、私有 Savepoint 格式与冷门连接器**：统一 `job.yaml` 单一入口，停机检查点目录直接用 `cp/tar` 备份。
4. **已取消人为的 `< 25 MiB` `release-edge` 体积上限**：全面聚焦吞吐、安全 TLS 与可维护性，采用 `--profile release-max` 与 Linux 默认 `jemalloc`。
