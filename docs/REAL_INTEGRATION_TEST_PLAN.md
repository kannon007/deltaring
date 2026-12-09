# DeltaRing 真实集成测试边界、自动销毁规范与硬件配置方案

> **目标**：把原本“纯内存/模拟桩”的外围测试升级为**真实数据库、真实对象存储、真实消息队列、真实外部引擎与真实进程协议**验证；所有外部容器**随测随起、纯内存运行、测完即毁、零数据卷残留**。
> **一键回归入口**：`powershell -ExecutionPolicy Bypass -File scripts/run_all_local_real_tests.ps1`（支持 `-SkipDocker` / `-SkipExternalReaders`）。

---

## 一、本机（Windows 8C / 16 GB 内存 / WSL2 限 4 GB）全部可测项与实测结果

原则：**串行单容器**（起一个 → 跑完立刻销毁 → 再起下一个），任意时刻容器内存 `< 600 MB`，不与 Rust 编译抢内存；全程遵守零禁令依赖红线（不引入 `rdkafka` / `iceberg` / `pgwire` / `aws-lc-rs` / `rustls`）。

| 优先级 | 测试项 | 真实依赖 / 运行方式 | 实测状态 | 测试入口与实测发现 |
| :---: | :--- | :--- | :---: | :--- |
| **P0** | **真 PG 16 逻辑复制（WAL -> DBLog -> Parquet）** | `postgres:16-alpine`（`--tmpfs` 内存盘，`wal_level=logical`） | **已通过** | `crates/deltaring-connectors/tests/real_pg16_logical_replication.rs`（3 用例）：纯 Rust 客户端 `pg_wal::client` 实测真 PG 16 `pgoutput` v1、DBLog 水位、14KB 外部 TOAST、在线加列 DDL、多表复用、断连重连及真库 `confirmed_flush_lsn` 推进 |
| **P0** | **真 PG 16 全 58 列类型覆盖与异常容错 → Iceberg v2** | `postgres:16-alpine`（`--tmpfs`）+ `uv`（PyIceberg / PyArrow / DuckDB） | **已通过** | `crates/deltaring-connectors/tests/real_pg16_all_types_and_anomalies.rs`（1 用例）：覆盖全部 12 大类 58 列及自定义 `ENUM`/`DOMAIN`/`COMPOSITE`；验证 `-0.0`、BC 公元前日期、14KB 外部 TOAST、全 NULL、`ROLLBACK` 零发射、7 类非法值进 1-bit `ParseError` 死信、`TRUNCATE` 与复合主键更新撤回，并经 PyIceberg/PyArrow/DuckDB 回读对齐 |
| **P0** | **真 PG 16 多段流转管道 → 真 SeaweedFS S3 Iceberg v2** | 串行 `postgres:16-alpine` → 销毁 → `chrislusf/seaweedfs:latest` + `uv`（PyIceberg） | **已通过** | `bins/deltaringd/tests/real_pg16_complex_join_offline_wholedb.rs`（`scenario2_s3_pipeline`）：PG 16 CDC 串联 JSON 抽取脱敏 → 过滤投影 → 主键去重 → SCD Type-2 慢变维（校验四本铁账、3 类死信与时间区间闭合），再经 `CloudIcebergV2Committer` 写入真 S3 并由 PyIceberg 直连回读 |
| **P0** | **真 PG 16 2 表 / 3 表级联流式 Join（盘上 Fjall）与 SQL 对账** | `postgres:16-alpine`（`--tmpfs`）+ 3 组本地盘 `FjallStateStore` | **已通过** | `bins/deltaringd/tests/real_pg16_complex_join_offline_wholedb.rs`（`real_pg16_multitable_stream_join_2table_and_3table_on_fjall_reconciled_with_sql`）：`users`/`orders`/`order_items` 三表复用，实测乱序先到明细、更新/删除撤回与外键改绑，2 表与 3 表宽表 Z-set 净结果与真库实时 `JOIN` 查询 100% 一致并落盘 Iceberg v2 |
| **P1** | **真 PG 16 无槽位离线拉取、流批一致与 Parquet 历史回刷** | `postgres:16-alpine`（零逻辑复制槽）+ `uv`（PyIceberg） | **已通过** | `bins/deltaringd/tests/real_pg16_complex_join_offline_wholedb.rs`（`real_pg16_offline_batch_pull_cdc_parity_and_parquet_historical_backfill`）：`PgQueryClient` 在只读可重复读事务内分片拉取与增量 `WHERE` 拉取（含 `NUMERIC 'NaN'` 进死信），与同数据 WAL CDC 跑同管道结果逐行一致；读取 v1 Parquet 重算新增列提交 v2 快照并通过 PyIceberg 校验 |
| **P1** | **真 PG 16 离线自动建表、多轮 DDL 演进与下游切换（Iceberg / StarRocks / Doris）** | `postgres:16-alpine`（零逻辑复制槽）+ `uv`（PyIceberg / PyArrow / DuckDB） | **已通过** | `crates/deltaring-connectors/tests/real_pg16_offline_auto_ddl_and_sink_swap.rs`：3 轮真库离线同步实测 0 行空表自动建表、运行期新增表自动建表、加列、`INT->BIGINT`、`REAL->DOUBLE`、`NUMERIC(10,2)->NUMERIC(18,2)` 精度扩宽、删列后同名换类型重加分配新 `field_id` 不复活旧值、不兼容改类型报错拦截，并用同一套上游代码经 `LakehouseTableSink` 无缝切换写入 Iceberg v2、StarRocks 与 Apache Doris；PyIceberg/DuckDB 回读 100% 对齐 |
| **P1** | **真 PG 16 整库同步（`FOR ALL TABLES` + 跨 Schema + 运行期建表）** | `postgres:16-alpine`（`--tmpfs`，`public` + `biz` 双 Schema） | **已通过** | `bins/deltaringd/tests/real_pg16_complex_join_offline_wholedb.rs`（`real_pg16_whole_database_sync_for_all_tables_multishema_dynamic_ddl_and_per_table_iceberg`）：`pg_catalog` 自动发现 10 表与复合主键，流中在线 `CREATE TABLE biz.dynamic_events` 零重启自动注册为第 11 表，11 张表分别落独立 Iceberg v2 并与真库逐表对账一致 |
| **P0** | **真 `psql 16` 客户端连 `deltaringd` 网关** | 同上 `postgres:16-alpine` 内置 `psql` + 宿主机 `deltaringd --serve-pg` 子进程 | **已通过** | `bins/deltaringd/tests/real_deltaringd_e2e.rs`（3 用例）：实测真 `psql 16` SSL 协商(`N`)、`SELECT version()`、`CREATE/SHOW/HOTSWAP/DROP PIPELINE` 与系统表查询 |
| **P0** | **真实进程管道与强杀恢复（`ipc_sidecar` + `Child::kill()`）** | 无需 Docker（真 OS 子进程 + 真盘 Parquet/Fjall） | **已通过** | `crates/deltaring-connector/tests/real_ipc_sidecar_subprocess.rs`（2 用例，真二进制管道 + `exit(137)` 截断帧检测）；`crates/deltaring-ring/tests/real_subprocess_sigkill_recovery.rs`（真强杀后重开 Parquet+Fjall 追平逐比特一致） |
| **P1** | **真 S3 对象存储（`CloudIcebergV2` & `SlateDB`）** | `chrislusf/seaweedfs:latest`（`--tmpfs` 内存盘，纯 Rust HTTP/1.1 `ObjectStore` 适配） | **已通过** | `crates/deltaring-connectors/tests/real_s3_iceberg_v2.rs`（标准 `s3://` 路径、真 S3 `If-None-Match: *` 返回 `412` 乐观锁冲突、加列演化、丢 hint 探测恢复、三层 Avro OCF 清单与 `BYTE_STREAM_SPLIT` Parquet 回读、`ListObjectsV2`）；`crates/deltaring-state/tests/real_s3_slatedb.rs` + `real_slatedb_local_fs_recovery.rs`（真 S3 / 真盘 SST+WAL 持久化、Foyer 淘汰、撕裂回滚与 32 组追平） |
| **P1** | **外部引擎（DuckDB / PyArrow / fastavro / PyIceberg）互通验证** | 临时 `uv` 环境（DuckDB 2.0.1 + PyArrow 26.0.1 + fastavro 1.14.0 + PyIceberg 0.12.0，测完自动删缓存） | **已通过** | `crates/deltaring-connectors/tests/real_external_parquet_iceberg_interop.rs`：浮点 Parquet 默认 `BYTE_STREAM_SPLIT` + ZSTD（`ALP` 按需开启并在 Rust 侧验证逐比特一致），PyArrow 26.0.1 与 DuckDB 2.0.1 全部正常回读（含 `-0.0` / `NaN` / `+Inf`、Mode-A 快照与 `PARQUET:field_id`）；标准三层 Iceberg v2 Avro OCF、列级统计上下界、物理类型归一化与 `s3://` 路径已通过 `fastavro 1.14.0`、官方 `PyIceberg 0.12.0`（全表扫描、加列演化与谓词下推文件裁剪 `plan_files`）及真 SeaweedFS S3 验证 |
| **P1** | **真 ADBC + 真 HTTP/1.1 StarRocks 2PC + 真 HTTP AsyncBatch** | 无需 Docker（真 `adbc_core 0.25` 驱动 + 真 `TcpListener` FE/BE/评分服务） | **已通过** | `crates/deltaring-connectors/tests/real_adbc_starrocks_async_http.rs`（3 用例）：ADBC 全生命周期；真 HTTP FE `307` 重定向至 BE、BE `503` 自动中止重试与幂等跳过；真 HTTP `/score` 配额封顶、超时/503/RST 降级 DLQ 与 L0 录播离线逐比特回放 |
| **P2** | **真 Apache Kafka 3.9.0 Broker（KRaft）** | `apache/kafka:3.9.0`（`--tmpfs` 内存盘，纯 Rust Kafka Wire 客户端） | **已通过** | `crates/deltaring-connectors/tests/real_kafka_broker_port.rs`：真 Kafka 建 2 分区 Topic、`Produce v3`（RecordBatch v2 + CRC32C）、`Fetch v4`、NULL-key 进 1-bit DLQ、四本铁账守恒及重启游标精确去重零丢行 |
| **P2** | **高危解析器确定性模糊轰炸** | 无需 Docker（20,000+ 截断/畸形/深度炸弹输入） | **已通过** | `crates/deltaring-connectors/tests/parser_fuzz_resilience.rs`（`pg_wal`、`pgwire`、`sql_ast`、`ipc_sidecar`、`L0DeterministicCache`、`avro_ocf`）；`crates/deltaring-plan/tests/parser_fuzz_resilience.rs`（`proto`、`spec_compiler`、`json_scanner` 512 层嵌套炸弹），零 panic / 零 OOM |

### PostgreSQL 100% 类型覆盖规则（`deltaring-connectors::postgres::pg_types`）

- **Tier-1 精确 Arrow 类型**：`BOOL`、`INT2`（`Int16`）、`INT4`、`INT8`/`OID`（`Int64`，`OID` 附 `deltaring:pg_oid=26`）、`FLOAT4`、`FLOAT8`、有界 `NUMERIC(p, s)`（`1<=p<=38, 0<=s<=p`，按 PG 15/16 的 11-bit 有符号 scale 解析为 `Decimal128(p, s)`）、`DATE`（`Date32`）、`TIME`（`Time64(Microsecond)`，拒收 `24:00:00` 并路由死信）、`TIMESTAMP`/`TIMESTAMPTZ`（微秒精度）与 `BYTEA`（`BinaryView`）。
- **Tier-2 全量无损兜底**：其余全部内置、无界/负精度 `NUMERIC`、几何、网络、范围、多范围、数组及自定义 `ENUM`/`DOMAIN`/`COMPOSITE` 与未知动态 OID 统一无损映射为 `Utf8View`，字段元数据保留 `deltaring:pg_oid`，彻底消除未知 OID 导致的管道拒收。
- **单行脏值隔离**：有界数值 `NaN`/溢出、`DATE`/`TIMESTAMP` 正负无穷、`TIME` 越界与非有限浮点均置位 1-bit `dlq_mask`（`ParseError`）旁路死信，不中断同步。

---

## 二、本机不能做（需 Linux / 更高配置）的真实测试

| 测试项 | 本机受限原因 | 处理策略 |
| :--- | :--- | :--- |
| **真实 StarRocks 集群 2PC 写入** | 官方 `starrocks/allin1-ubuntu` 镜像 `3~5 GB`、启动吃 **`4~8 GB` 内存**（FE+BE），在 16 GB 笔记本上叠加上 Rust 编译和 WSL2 极易 OOM/卡死 | 本机已用真 HTTP/1.1 FE/BE 服务端测完 307 重定向与 2PC 状态机；真 StarRocks 放到 32 GB+ Linux 机执行 |
| **Linux 生产态 `jemalloc` 与物理 RSS 背压** | `tikv-jemallocator` 条件编译限定 `target_os = "linux"`，Windows 开发机不编译该路径 | 在原生 Linux 测试机编译并压测 `75% / 88%` 真实 RSS 背压 |
| **200+ 张真表持续高吞吐压测 & 24h 长稳防泄漏** | 笔记本散热降频 + 16 GB 内存余量不足，无法同时承载高负载 PG + 高并发 `deltaringd` 长时间压测 | 放到独立 Linux 压测机 |
| **真跨节点物理网络 Arrow Flight Shuffle & Fugue 断网/丢包演练** | 本机只能跑 `127.0.0.1` 回环，无法复现真实网卡拥塞、跨机时钟漂移、真实 `tc netem` 丢包/延迟与整机断电 | 放到 2~3 台同内网 Linux 节点压测 |
| **真公有云 S3 / 对象存储跨区弱网与限流测试** | 本机 SeaweedFS S3 覆盖协议语义与 `412` CAS，不含真实公网抖动与云厂商 `503 SlowDown` 限流 | 上线前在云上临时桶跑一次性准入测试，测完清空删桶 |

---

## 三、如果要“测试所有”，需要的硬件配置清单

按测试深度分三档，避免一开始过度采购：

| 档位 | 目标覆盖范围 | CPU | 内存 | 磁盘（空闲） | 操作系统 / 环境 | 说明 |
| :--- | :--- | :---: | :---: | :---: | :--- | :--- |
| **档位 1：日常开发机（当前本机已全部跑通）** | 全仓单测 + 真 PG 16 + 真 `psql` + 真 SeaweedFS S3 + 真 Apache Kafka 3.9 + 真 DuckDB/PyArrow/fastavro/PyIceberg + 真进程强杀 + 模糊测试（覆盖 `~85%` 真实风险） | 8 核（i5-12450H 已满足） | **16 GB**（WSL2 限 `4 GB`） | 数据盘 **`>= 60 GB`** | Windows 11 + Docker Desktop（数据盘安装） | 无需花钱，当前电脑已完整跑通全部本机真实测试 |
| **档位 2：全栈单机联调机（含 StarRocks + Linux 生产态）** | 档位 1 全部 + **真 StarRocks 2PC 容器** + **Linux `jemalloc` 真实 RSS 背压** + **200+ 表真 PG WAL 并发压测**（覆盖 `~95%` 风险） | **16 核**（x86_64，需支持 AVX2 跑 StarRocks BE） | **32 GB**（推荐 64 GB） | **200 GB NVMe SSD** | **原生 Ubuntu 24.04 LTS** + Docker Engine | 建议原生 Linux，免 WSL2 双重内存开销，直接测 Linux `jemalloc` |
| **档位 3：分布式上线准入压测环境** | 档位 2 全部 + **跨物理机 Arrow Flight Shuffle** + **真实网卡 Fugue 65,536 VNode 热迁移** + **`tc` 弱网丢包/整机断电** + **24h 长稳**（`100%` 准入覆盖） | **2~3 台 × 16 核** | **单台 32~64 GB** | **单台 200~500 GB NVMe** | **Ubuntu 24.04 LTS** + 内网万兆/千兆 + 独立云 S3 桶 | 版本发布前按小时租用云主机跑完即释放，无需长期包月 |

---

## 四、临时容器“测完自动销毁 + 零数据盘残留”硬规约

所有真实容器集成测试强制遵守以下 5 条，确保**不常驻进程、不残留匿名卷、不撑爆硬盘**：

1. **纯内存运行，禁止落盘产生匿名卷**：
   - `postgres:16-alpine` 挂载 `--tmpfs /var/lib/postgresql/data:rw,size=256m`；
   - `chrislusf/seaweedfs:latest` 挂载 `--tmpfs /data:rw,size=256m`；
   - `apache/kafka:3.9.0` 挂载 `--tmpfs /tmp/kraft-combined-logs:rw,size=256m,mode=1777`。
2. **双保险强制销毁**：
   - 启动参数必带 `--rm` 和随机本地回环端口 `-p 127.0.0.1::<port>`（不暴露公网、不冲突）。
   - Rust 测试代码用 RAII `Drop` 守卫托管容器 ID：**无论测试通过、断言失败还是 panic**，`Drop` 自动执行 `docker rm -f -v <container_id>`。
3. **统一标签 + 入口脚本 `try / finally` 兜底**：
   - 所有测试容器必带 `--label deltaring.ephemeral=true`。
   - `scripts/run_all_local_real_tests.ps1` 的 `finally` 块统一清扫遗留容器并校验 `containers=0, volumes=0`。
4. **本地临时文件零残留**：
   - 测试生成的 Parquet / Fjall / SlateDB 目录及 `uv` 临时缓存统一落在 `deltaring_state::ScopedTempDir`，退出作用域自动 `remove_dir_all`。
5. **Windows WSL2 资源硬封顶**：
   - 用户目录 `.wslconfig` 配置 `memory=4GB`、`processors=4`、`autoMemoryReclaim=gradual`、`sparseVhd=true`。平时不测容器时可直接退出 Docker Desktop，后台内存占用归 `0`。
