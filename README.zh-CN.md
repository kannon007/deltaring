# DeltaRing

[English](README.md) | **简体中文**

**DeltaRing** 是一个基于 **Safe Rust + Apache Arrow (`60.2`) + DBSP $\mathbb{Z}$-set 代数** 构建的速度优先、零序列化流批一体增量同步与有状态计算微内核（全功能工具链 `deltaring` + 单作业执行器 `deltaringd` + 隔离官方驱动的独立 MongoDB 进程外连接器 `deltaring-mongo-sidecar`）。

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-1.85%2B-orange.svg)](rust-toolchain.toml)

---

## 快速启动（`run <job>` 单作业进程模型）

DeltaRing 采用纯粹的 **「一作业 = 一进程」** 运行模型（无空载常驻多租户 Session 服务端）：
- **离线批作业（`full_snapshot` / `incremental_batch`）**：提交并核对五项行数守恒账本后，输出结构化 JSON 结算单并立即 `exit(0)` 退出，天然对接定时与工作流调度器。
- **实时流作业（`cdc_only` / `snapshot_then_cdc`）**：前台阻塞持续运行（单进程复用 1 条连接同步同库 `200+` 张表），后台常驻与崩溃拉起 100% 交由 `systemd` / Docker / Kubernetes 托管，支持 `SIGTERM`/`SIGINT` 优雅落检查点停机与 `SIGHUP` `< 5 ms` 热重载。

### 1. 编译与微内核自检

```bash
# 运行全工作区单测与真实集成测试
cargo test --workspace --all-features

# 运行微内核端到端离线自检
cargo run -p deltaringd -- --self-check

# 构建速度优先的统一发布二进制（--profile release-max：opt-level=3、fat LTO、Linux 默认 jemalloc）
cargo build --profile release-max -p deltaring-cli -p deltaringd -p deltaring-mongo-sidecar

# 可选：构建多阶段精简 Debian 容器镜像（内含 deltaring、deltaringd 与 deltaring-mongo-sidecar）
docker build --build-arg TARGET_CPU=x86-64-v3 -t deltaring:latest .
```

### 2. 零 Rust 代码运行声明式 `job.yaml`

仓库在 [examples/jobs/](examples/jobs/) 提供了 5 套经 CI 自动校验的生产模板（统一采用原生 `rustls` TLS/HTTPS 与 `${ENV:...}` 密钥注入，零硬编码口令）：
- [pg_to_iceberg_tls.yaml](examples/jobs/pg_to_iceberg_tls.yaml) — PostgreSQL 16 TLS `verify_full` -> Iceberg v2 S3 HTTPS + 自动 `compact`
- [mysql_to_clickhouse.yaml](examples/jobs/mysql_to_clickhouse.yaml) — MySQL 8 GTID TLS -> ClickHouse 24+ HTTPS `CollapsingMergeTree`
- [kafka_to_postgres.yaml](examples/jobs/kafka_to_postgres.yaml) — Kafka TLS + SASL `SCRAM-SHA-256` -> PostgreSQL 2PC + `C2` 隐私脱敏
- [mongo_to_iceberg.yaml](examples/jobs/mongo_to_iceberg.yaml) — MongoDB 7 Sidecar TLS -> Iceberg v2（本地 / S3）
- [pg_reconcile_and_shadow.yaml](examples/jobs/pg_reconcile_and_shadow.yaml) — PG -> PG，含 `C1` 对账 + SQL 转换 + `P4` HTTPS 微批外呼

```bash
# 上线前一键环境、TLS 与权限预检（校验复制权限、REPLICA IDENTITY、主键与磁盘余量）
deltaring doctor examples/jobs/pg_to_iceberg_tls.yaml

# 本地抽样试跑（不写目标库、不改检查点，打印输出预览与死信）
deltaring dry-run examples/jobs/pg_to_iceberg_tls.yaml --limit 20

# 启动作业（批作业跑完即 exit(0)；流作业前台运行交由 systemd/容器常驻）
deltaring run examples/jobs/pg_to_iceberg_tls.yaml

# 或离线预编译为自包含 job.pb（内嵌编译后 SQL 拓扑与 Wasm），交由 deltaringd 确定性执行
deltaring compile examples/jobs/pg_to_iceberg_tls.yaml -o orders_cdc.pb --discover-schemas --embed-wasm
deltaringd run orders_cdc.pb
```

Linux 生产主机可直接部署已加固的 `systemd` 服务模板 [deploy/systemd/deltaring@.service](deploy/systemd/deltaring@.service)。

### 3. 生产运维与增值 CLI 全套命令

```bash
# 读取原子 status.json 查看实时延迟与五项行数守恒账本
deltaring status orders_cdc.yaml --json

# 改版前离线对比新旧配置及已有检查点状态快照兼容性
deltaring diff orders_v1.yaml orders_v2.yaml

# 检索、导出或在下游扩列修表后重投滚动 Zstd Parquet 死信
deltaring dlq list orders_cdc.yaml --limit 50
deltaring dlq replay --job orders_cdc.yaml --table public.orders

# 单独追平被隔离的故障表，无需重导其余健康表
deltaring recover-table orders_cdc.yaml --table public.orders

# [C1] 零扫库 65,536 分桶财务对账单与秒级单桶热修
deltaring reconcile orders_cdc.yaml --format json --out report.json --repair

# [C4] 免 JVM 单二进制数据湖碎文件与 Equality Delete 合并及安全孤儿清理
deltaring compact orders_cdc.yaml --target-file-mb 128 --keep-snapshots 5 --gc-orphans

# [C3] 分叉线上检查点快照与录制外呼缓存做新旧逻辑影子对比（零写生产表、零外部 API 扣费）
deltaring shadow-diff --baseline orders_v1.yaml --candidate orders_v2.yaml --fail-on-diff

# 编译有状态 ANSI SELECT SQL / 一键导出纯 Safe Rust 算子 / 离线校验 Wasm ABI v2
deltaring compile --sql "SELECT symbol, price / volume AS unit_px FROM ticks WHERE volume > 0.0" \
  --table "ticks:symbol:utf8,price:f64,volume:f64" -o plan.pb
deltaring eject --plan plan.pb -o cartridge.rs
deltaring validate-wasm my_operator.wasm --max-memory-mb 16 --json
```

---

## 1. 实测性能与核心红线

以下指标均由 `--release`（`-O3`、`lto="thin"`、`codegen-units=1`）构建通过 `scripts/verify_release_gates.ps1` 实测得出：

| 压测 / 门禁项 | 实测指标 | 目标红线 |
| :--- | :--- | :--- |
| **跨线程微批环网延迟**（`rtrb` SPSC，`batch=64`） | **`P50 = 4.10 µs`** · **`P99 = 4.70–5.30 µs`** | `< 2,000 µs`（`2 ms`） |
| **百万 Key 有状态算子单核吞吐**（`1,048,576` Key，SoA + ROF） | 中位数 **`5.73 M rows/s`**（峰值 **`6.17 M/s`**） | 单核零序列化直算 |
| **32 组 `VNode` 页式 CoW 快照冻结**（`1,048,576` 注册 Key） | 冻结 **`5.3–6.7 µs`** · 并发写页开销 **`2.73%`** | `< 3%` 内存波动，强一致 `Read-Your-Writes` |
| **流批逐比特确定性**（`batch=64` vs `batch=16,384`） | 导出 Parquet 哈希 **`100%` 一致**（`0x9486fd006a4258e9`） | 含脏行、撤回、心跳与加列逐字节相等 |
| **连接器快路径与 200 表 VOQ**（`connector_stage2_bench`） | 直通 **`870 M/s`** · `__op` **`296 M/s`** · Path C **`2.49 M/s`** · 200 表 VOQ **`141 M/s`** · 32k 桶指纹 **`7.88 M/s`** | 零拷贝 Arrow `StringView` / `BinaryView` |
| **硬件加密、列式 PG 与连接池 HTTP**（`--release` 热点实测） | PG 文本解码 **`8.50 M/s`**（`49.7x`）· C2 脱敏 **`8.83 M/s`**（`11.5x`）· Kafka CRC32C **`20.3 GB/s`**（`42.2x`）· Chunked **`326 MB/s`**（`23.9x`） | 纯 Rust `rustls`/`ring` + `ureq` 连接池，零 `aws-lc-rs`/`openssl-sys` |
| **速度优先统一发布配置**（`--profile release-max`） | `opt-level=3`、`lto="thin"`、`panic="abort"`、Linux 默认 `jemalloc` | `deltaringd` `50.95 MiB`、`deltaring` `54.15 MiB`、`deltaring-mongo-sidecar` `14.48 MiB` |
| **长稳防泄漏压测**（`T4 --release`，322 批次） | `RSS 11.49 → 12.47 MiB` · `0` 账本错 | 200 表 VOQ + Ring + GC + Sidecar + HTTP 外呼零泄漏 |

---

## 2. 支持的数据源、目标与拓展能力矩阵

全部数据库、消息队列、湖仓、Webhook 与 HTTP 外呼均原生支持统一 **`rustls`（`ring` 后端）TLS 1.2/1.3 与 mTLS**（`disable | prefer | require/verify_full | verify_ca | insecure_skip_verify`）、共享 Keep-Alive 连接池同步 HTTP/HTTPS（`ureq`）以及硬件加速密码学与校验库（`sha2`、`hmac`、`pbkdf2`、`rsa`、`crc32c`、`crc32fast`）。

| 数据系统 / 协议 | 源端能力（Source） | 目标端能力与提交语义（Sink） | 接入方式 |
| :--- | :--- | :--- | :--- |
| **PostgreSQL 16** | TLS `SSLRequest` + `SCRAM-SHA-256`/`MD5`、`ctid`/`(tableoid,ctid)` 无主键与主键分片、列式文本解码、`pgoutput` v1/v2 大事务流式溢写/保存点、分区表折叠、TOAST 缓存、逻辑心跳 | 微批 SQL 与 `COPY BINARY` 暂存归并（`SingleTxnLedger` / `Prepared2Pc`）、启动期孤儿 `UNLOGGED` 表回收 | 原生 Safe Rust |
| **MySQL 8.0 / MariaDB** | TLS `CLIENT_SSL` + `caching_sha2_password` RSA-OAEP 与 `mysql_native_password`、复合主键分片、Binlog Row v2 / MySQL 与 MariaDB GTID、Zstd 压缩事务流式解压、影子表过滤、主从切换 GTID 续传 | `ON DUPLICATE KEY UPDATE`、局部列更新、在线安全改表（`SingleTxnLedger` / `Xa2Pc`） | 原生 Safe Rust |
| **Apache Kafka 3.9+** | 纯 Rust 线协议 + TLS（零 `rdkafka`）、`SASL/PLAIN` 与 `SCRAM-SHA-256`、`None/Snappy/LZ4/Zstd`、动态扩分区、`READ_COMMITTED`、5 类列存编解码（`CDC JSON`/`JSONL`/`CSV`/`Arrow IPC`/动态 `Protobuf`） | 幂等与事务 `Produce`（`IdempotentReplay` + `InFlightEpochFence`） | 原生 Safe Rust |
| **Apache Iceberg v2 与对象存储文件** | 本地盘、连接池 HTTPS S3 SigV4（`If-None-Match` CAS）、Iceberg REST Catalog、隐藏分区（`bucket`/`truncate`/`day`/`hour`）、Equality Delete MoR 读取、Parquet/CSV 增量文件 | 多分区并发 S3 上传数据文件 + Equality Delete 文件、`AtomicCas`、`deltaring compact` 自动合并与 Fail-Closed 孤儿清理 | 原生 Safe Rust |
| **ClickHouse 24+** | 连接池 HTTPS 键集分片 `ClickHouseSource`（`FORMAT ArrowStream`），原生兼容 `C1` 对账 | 合并 `ArrowStream` POST；Z-set `+1/-1` 零哈希表直映 `CollapsingMergeTree` / `VersionedCollapsingMergeTree` `Sign` 列、`ReplacingMergeTree`、去重令牌防重 | 原生 Safe Rust |
| **StarRocks / Apache Doris** | 并行分片 `OlapSource`（TLS） | 多 FE 自动故障切换、实时 `DESCRIBE` 反射、自动动态日期分区、零哈希 `__op` 连接池 HTTP/HTTPS `TwoPhase` Stream Load | 原生 Safe Rust |
| **MongoDB 7** | 独立二进制 `deltaring-mongo-sidecar`（官方驱动 `mongodb = "=3.6.0"` + `bson 3.1`、TLS、`SCRAM-SHA-256`、标准 Canonical ExtJSON v2 与 `Decimal128`、`--doctor` 探针）、混合 `_id` 分片、`_overflow_json(128)`、Change Streams `resumeAfter` | 幂等有序 `bulkWrite` + `InFlightEpochFence` | 独立 IPC Sidecar |
| **Oracle / SQL Server** | `AdbcSqlBridge`（C 驱动默认子进程隔离）、Oracle `AS OF SCN` / `ROWID`、MSSQL `SNAPSHOT` / `MIN_ACTIVE_ROWVERSION()-1`、分块 LOB + 1-bit 死信、CDC Sidecar 协议适配 | 方言 `MERGE INTO` / `DELETE` / 暂存表（`AdbcDialectSink`） | ADBC + IPC Sidecar |

### 计算、合规与外部增广能力
- **有状态 ANSI `SELECT` SQL**：`INNER / LEFT JOIN`（精确 `SIDE_RCNT`）、编译期防未来函数 `AS OF JOIN`（`t_right <= t_left`）、`TUMBLE / HOP` 事件时间窗口、`ROW_NUMBER() = 1` 去重、水位驱动确定性 State TTL 及一键 `eject` 导出 Safe Rust。
- **无状态多列 Wasm 插件**：Arrow C ABI v2 多列零拷贝（`Int64`/`Float64`/`Decimal128`/`Timestamp`/`Utf8View`/`BinaryView`，每瓦片强制 `deltaring_reset_arena`，`< 5 ms` 热换，见 [examples/wasm-guest-v2](examples/wasm-guest-v2)）。
- **流式零拷贝隐私脱敏（`C2`）**：基于硬件加速 HMAC 的跨 50 表外键 `JOIN` 一致令牌化、保格式掩码、JSON 路径原位脱敏与跨重启持久化 `NewColumnPolicy`（`allow | mask_default | pause_table`）。
- **通用 HTTPS 微批外呼（`P4`）与影子对比沙盒（`C3`）**：64 行合批 Keep-Alive HTTPS 增广、单会话硬配额与 L0 录播缓存（`callout_l0.bin`），支持 `deltaring shadow-diff` 离线零扣费逐比特对比。

---

## 3. 一键发版门禁与真容器实测脚本

```powershell
# 全量发版门禁（静态 <=400 行/2-unsafe/DAG/依赖守卫、Clippy、全仓单测、release-max 构建与自检、T5 基准、T4 长稳及 6 大真容器）
powershell -ExecutionPolicy Bypass -File scripts/verify_release_gates.ps1

# 无 Docker 本地快速回归门禁
powershell -ExecutionPolicy Bypass -File scripts/verify_release_gates.ps1 -SkipDocker -SkipExternalReaders

# 全量本地真集成测试（所有容器纯内存 --tmpfs，测完强制校验 containers=0 volumes=0）
powershell -ExecutionPolicy Bypass -File scripts/run_all_local_real_tests.ps1
```

---

## 4. 权威文档与开源许可

- [成熟产品功能完善清单](docs/PRODUCT_MATURITY_CHECKLIST.md) · [目录架构与依赖 DAG](docs/architecture/DIRECTORY_DESIGN.md) · [异构连接器架构设计](docs/architecture/CONNECTOR_ARCHITECTURE.md)
- [Sidecar IPC 协议规范（`DIPC` v1）](docs/SIDECAR_PROTOCOL.md) · [真实集成测试边界与硬件方案](docs/REAL_INTEGRATION_TEST_PLAN.md) · [微内核架构不变量指南](AGENTS.md)
- **开源许可**：[Apache License, Version 2.0](LICENSE)
