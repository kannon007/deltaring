# DeltaRing 真实集成测试边界、自动销毁规范与硬件配置方案

> **目标**：把外围测试全部建立在**真实数据库、真实对象存储、真实消息队列、真实 TLS 证书、真实外部引擎与真实 OS 进程协议**验证之上；所有外部容器**随测随起、纯内存运行、测完即毁、零数据卷残留**。
> **一键回归入口**：`powershell -ExecutionPolicy Bypass -File scripts/run_all_local_real_tests.ps1`（支持 `-SkipDocker` / `-SkipExternalReaders`）。

---

## 一、本机（Windows 8C / 16 GB 内存 / WSL2 限 4 GB）全部可测项与实测结果

原则：**串行单容器**（起一个 → 跑完立刻销毁 → 再起下一个），任意时刻容器内存 `< 600 MB`，不与 Rust 编译抢内存；全程严守依赖守卫红线（零 `rdkafka-sys` / `iceberg` / `aws-lc-rs` / `aws-lc-sys` / `openssl-sys` / `tonic` / `arrow-flight`；所有 TLS 统一使用纯 Rust `rustls` + `ring`）。

| 优先级 | 测试项 | 真实依赖 / 运行方式 | 实测状态 | 测试入口与实测范围 |
| :---: | :--- | :--- | :---: | :--- |
| **P0** | **真 PG 16 逻辑复制（WAL -> DBLog -> Parquet）** | `postgres:16-alpine`（`--tmpfs` 内存盘，`wal_level=logical`） | **已通过** | `crates/deltaring-connectors/tests/real_pg16_logical_replication.rs`：纯 Rust 客户端实测真 PG 16 `pgoutput` v1/v2、DBLog 水位、14KB 外部 TOAST、在线加列 DDL、多表复用、断连重连及真库 `confirmed_flush_lsn` 推进 |
| **P0** | **真 PG 16 全 58 列类型覆盖与异常容错 → Iceberg v2** | `postgres:16-alpine`（`--tmpfs`）+ `uv`（PyIceberg / PyArrow / DuckDB） | **已通过** | `crates/deltaring-connectors/tests/real_pg16_all_types_and_anomalies.rs`：覆盖全部 12 大类 58 列及自定义 `ENUM`/`DOMAIN`/`COMPOSITE`；验证 `-0.0`、公元前日期、14KB 外部 TOAST、全 NULL、`ROLLBACK` 零发射、7 类非法值进 1-bit `ParseError` 死信、`TRUNCATE` 与复合主键更新撤回，并经 PyIceberg/PyArrow/DuckDB 回读对齐 |
| **P0** | **真 PG 16 多段流转管道、2/3 表 Fjall Join、离线一致与整库同步** | 串行 `postgres:16-alpine` → `chrislusf/seaweedfs:latest` + 本地盘 `FjallStateStore` | **已通过** | `bins/deltaringd/tests/real_pg16_complex_join_offline_wholedb.rs`：验证 JSON 抽取脱敏 → 过滤投影 → 主键去重 → SCD Type-2 写入真 S3、2 表与 3 表级联 Join 与真库 SQL 100% 对齐、离线拉取与 CDC 逐行一致以及 `FOR ALL TABLES` 跨 Schema 动态建表自动注册 |
| **P0** | **真 PG 16 单作业直跑、生产边界、VOQ/双向与 M2 GC / C2 脱敏守卫** | `postgres:16-alpine`（`--tmpfs`） | **已通过** | `bins/deltaringd/tests/real_pg16_job_run_e2e.rs`、`real_pg16_m2_gc_and_c2_guard.rs`、`crates/deltaring-connectors/tests/real_pg16_prod_edge_e2e.rs`（`SCRAM`/`MD5`、`pgoutput` v2 分区表折叠、逻辑心跳）与 `real_pg16_stage2_voq_skew_fingerprint_and_bidirectional.rs` |
| **P0** | **真 MySQL 8.0 Binlog GTID、XA 2PC、生产边界与单作业直跑** | `mysql:8.0`（`--tmpfs`） | **已通过** | `crates/deltaring-connectors/tests/real_mysql8_binlog_gtid_and_xa_sink.rs`、`real_mysql8_prod_edge_e2e.rs`（Zstd 压缩事务、影子表过滤、主从切换）、`bins/deltaringd/tests/real_mysql8_job_run_e2e.rs` 与 `real_stage4_cross_db_pg16_mysql8_chaos.rs` |
| **P0** | **真 TLS 1.2/1.3 加密传输与示例模板校验** | 无需 Docker（`rcgen` 自签 CA/服务端/客户端证书 + `rustls`） | **已通过** | `crates/deltaring-connectors/tests/real_tls_e2e.rs`（HTTPS 自定义 CA、mTLS、SNI/证书校验失败拒连、PG `SSLRequest`/MySQL `CLIENT_SSL` TLS 升级）；`bins/deltaring-cli/tests/examples_yaml_validate.rs`（全量 `examples/jobs/*.yaml` 严格解析、校验与零硬编码口令核查） |
| **P0** | **真 OS 子进程单作业执行、强杀恢复、VOQ 磁盘溢写与 `ipc_sidecar`** | 无需 Docker（真 OS 子进程 + 真盘 Parquet/Fjall） | **已通过** | `bins/deltaringd/tests/real_deltaringd_e2e.rs`、`real_deltaringd_run_e2e.rs`、`bins/deltaring-cli/tests/real_deltaring_cli_run_compile_e2e.rs`、`crates/deltaring-connector/tests/real_ipc_sidecar_subprocess.rs`、`real_voq_disk_spill_and_fifo.rs`、`crates/deltaring-connectors/tests/real_mongo_sidecar_subprocess.rs`、`crates/deltaring-ring/tests/real_subprocess_sigkill_recovery.rs` |
| **P1** | **真 S3 对象存储（`CloudIcebergV2` / `M2 Sync` / `SlateDB`）** | `chrislusf/seaweedfs:latest`（`--tmpfs` 内存盘） | **已通过** | `crates/deltaring-connectors/tests/real_s3_iceberg_v2.rs`、`real_seaweedfs_s3_m2_e2e.rs`（`If-None-Match` 412 CAS、并行多分区上传、隐藏分区与 `C4` 合并）；`crates/deltaring-state/tests/real_s3_slatedb.rs` + `real_slatedb_local_fs_recovery.rs` |
| **P1** | **真 ClickHouse 24 原生 `ArrowStream` 与合并树语义** | `clickhouse/clickhouse-server:24-alpine`（`--tmpfs`） | **已通过** | `crates/deltaring-connectors/tests/real_clickhouse24_m2_e2e.rs`（合批 `ArrowStream` POST、`Collapsing`/`VersionedCollapsing`/`ReplacingMergeTree`、去重令牌与 `C1` 对账） |
| **P1** | **真 Apache Kafka 3.9.0 KRaft Broker 源/汇全链路** | `apache/kafka:3.9.0`（`--tmpfs` 内存盘） | **已通过** | `crates/deltaring-connectors/tests/real_kafka_broker_port.rs`、`real_kafka_source_sink_e2e.rs`（纯 Rust 线协议、CRC32C、SASL、多压缩、事务提交与重启精确去重） |
| **P1** | **真 MongoDB 7 官方驱动独立 Sidecar（含 `--doctor` 与 C1 修复）** | `mongo:7`（`--tmpfs` 内存盘）+ 独立进程 `deltaring-mongo-sidecar` | **已通过** | `bins/deltaring-mongo-sidecar/tests/real_mongo7_sidecar_e2e.rs`（`mongodb = "=3.6.0"` + `bson 3.1`、`SCRAM-SHA-256`、混合 `_id` 分片、`_overflow_json`、Change Streams 重启续传、`--doctor` 探针与 `C1` 单桶热修） |
| **P1** | **外部引擎（DuckDB / PyArrow / fastavro / PyIceberg）互通验证** | 临时 `uv` 环境（测完自动删缓存） | **已通过** | `crates/deltaring-connectors/tests/real_external_parquet_iceberg_interop.rs` 与 `real_pg16_offline_auto_ddl_and_sink_swap.rs` |
| **P1** | **真 ADBC + HTTP StarRocks 2PC + HTTPS 外呼 + 编解码/黑洞超时 + M2/商业 CLI（C1–C4）** | 无需 Docker（真 `adbc_core 0.25` + 真 `TcpListener`） | **已通过** | `real_adbc_starrocks_async_http.rs`、`real_tcp_blackhole_timeouts.rs`、`real_stream_formats_codecs.rs`、`real_http_callout_e2e.rs`、`real_oracle_mssql_adbc_sidecar_e2e.rs`、`m2_checkpoint_gc_and_preflight.rs`、`m2_sql_stateful_and_expr.rs`、`m2_privacy_c2.rs`、`m2_wasm_abi_v2.rs`、`m2_resource_guard_and_reaper.rs`、`m2_lakehouse_olap_and_c4_real.rs`、`real_c1_reconcile_and_hot_repair_e2e.rs`、`real_c3_shadow_diff_e2e.rs`、`real_m2_c4_compact_cli_e2e.rs`、`real_t4_endurance_stress.rs` |
| **P1** | **S1/S2/S3 并行、镜像自愈与确定性故障仿真（DST）** | 无需 Docker（`SimRng` + 虚拟盘/对象存储/注错 Sink，200 种子 600 组故障） | **已通过** | `crates/deltaring-connectors/tests/s1_parallel_pipeline_and_encoding.rs`、`s2_checkpoint_mirror_and_faults.rs`、`s3_dst_simulation.rs`（含 `dst/v03_wire_speed_dst.rs` 线速解码与流式写入确定性仿真） |
| **P1** | **Wave A 云存储、Iceberg REST、Hive 文件湖与云 PG/MySQL 衍生库协议测试** | 无需 Docker（真本地 `TcpListener` HTTP/TLS 协议桩 + 真盘 Parquet/JSONL/CSV） | **已通过** | `crates/deltaring-connectors/tests/wave_a_s3_rest.rs`（S3/OSS/COS/R2 寻址与 IAM 认证、REST OAuth2/SigV4/vended creds）、`wave_a_files_hive.rs`（Hive 分区 Parquet/JSONL/CSV）、`wave_a_pg_cloud.rs`（RDS/PolarDB/Supabase/Neon/openGauss）、`wave_a_mysql_cloud.rs`（MariaDB GTID/TiDB/OceanBase/PolarDB） |
| **P1** | **Wave B 搜索、缓存、Schema Registry 与 NATS JetStream 协议测试** | 无需 Docker（真本地 `TcpListener` HTTP/RESP/NATS 线协议桩 + 并发/重试/路由仿真） | **已通过** | `crates/deltaring-connectors/tests/wave_b_search.rs`（ES/OpenSearch `_bulk`/PIT/`429` 重试）、`wave_b_redis.rs`（RESP2/3 流水线/Cluster `-MOVED`/`-ASK`/`XREAD`）、`wave_b_schema_registry.rs`（Confluent/Redpanda/Karapace 5 字节头 + Avro/Protobuf/JSON Schema）、`wave_b_nats.rs`（JetStream Pull/`Nats-Msg-Id`） |
| **P1** | **Wave C 云数仓（BigQuery / Snowflake）与通用 HTTP Bulk 协议测试** | 无需 Docker（真本地 `TcpListener` HTTPS/REST 桩 + 真 RS256 JWT 签验） | **已通过** | `crates/deltaring-connectors/tests/wave_c_bigquery.rs`（RS256 SA JWT、Parquet Load Job、`MERGE INTO`、`tabledata.list`）、`wave_c_snowflake.rs`（Key-Pair RS256 JWT、SQL REST v2 `202` 轮询、`external_s3_stage` `COPY INTO`）、`wave_c_http_sink.rs`（`json_array`/`ndjson`/`cdc_json`、HMAC-SHA256、`Idempotency-Key`、`429`/`5xx` 重试） |
| **P2** | **高危解析器确定性模糊轰炸** | 无需 Docker（20,000+ 截断/畸形/深度炸弹输入） | **已通过** | `crates/deltaring-connectors/tests/parser_fuzz_resilience.rs`、`crates/deltaring-gateway/tests/gateway_fuzz_resilience.rs`（`L0DeterministicCache`）、`crates/deltaring-plan/tests/parser_fuzz_resilience.rs`，零 panic / 零 OOM |

### PostgreSQL 100% 类型覆盖规则（`deltaring-connectors::postgres::pg_types`）

- **Tier-1 精确 Arrow 类型**：`BOOL`、`INT2`（`Int16`）、`INT4`、`INT8`/`OID`（`Int64`，`OID` 附 `deltaring:pg_oid=26`）、`FLOAT4`、`FLOAT8`、有界 `NUMERIC(p, s)`（`1<=p<=38, 0<=s<=p`，按 PG 15/16 的 11-bit 有符号 scale 解析为 `Decimal128(p, s)`）、`DATE`（`Date32`）、`TIME`（`Time64(Microsecond)`，拒收 `24:00:00` 并路由死信）、`TIMESTAMP`/`TIMESTAMPTZ`（微秒精度）与 `BYTEA`（`BinaryView`）。
- **Tier-2 全量无损回退**：其余全部内置、无界/负精度 `NUMERIC`、几何、网络、范围、多范围、数组及自定义 `ENUM`/`DOMAIN`/`COMPOSITE` 与未知动态 OID 统一无损映射为 `Utf8View`，字段元数据保留 `deltaring:pg_oid`，彻底消除未知 OID 导致的管道拒收。
- **单行脏值隔离**：有界数值 `NaN`/溢出、`DATE`/`TIMESTAMP` 正负无穷、`TIME` 越界与非有限浮点均置位 1-bit `dlq_mask`（`ParseError`）旁路死信，不中断同步。

---

## 二、本机不能做（需 Linux / 更高配置）的真实测试

| 测试项 | 本机受限原因 | 处理策略 |
| :--- | :--- | :--- |
| **真实 StarRocks 集群 2PC 写入** | 官方 `starrocks/allin1-ubuntu` 镜像 `3~5 GB`、启动吃 **`4~8 GB` 内存**（FE+BE），在 16 GB 笔记本上叠加上 Rust 编译和 WSL2 极易 OOM | 本机已用真 HTTP FE/BE 服务端测完 307 重定向与 2PC 状态机；真 StarRocks 放到 32 GB+ Linux 机执行 |
| **Linux 生产态 `jemalloc` 与物理 RSS 背压** | `tikv-jemallocator` 条件编译限定 `target_os = "linux"`，Windows 开发机不编译该路径 | 在原生 Linux 测试机以 `--profile release-max` 编译并压测 `75% / 88%` 真实 RSS 背压 |
| **200+ 张真表持续高吞吐压测 & 24h 长稳防泄漏** | 笔记本散热降频 + 16 GB 内存余量不足，无法同时承载高负载 PG + 高并发 `deltaring` 长时间压测 | 放到独立 Linux 压测机（`cgroup v2` 硬限 `4C8G`）执行 |
| **真公有云 S3 / 对象存储跨区弱网与限流测试** | 本机 SeaweedFS S3 覆盖协议语义与 `412` CAS，不含真实公网抖动与云厂商 `503 SlowDown` 限流 | 上线前在云上临时桶跑一次性准入测试，测完清空删桶 |
| **重型商业数据库（Oracle / SQL Server）完整容器演练** | 官方镜像体积大且许可与内存占用高 | 本机已通过 `real_oracle_mssql_adbc_sidecar_e2e` 验证 ADBC 子进程隔离、分块 LOB 与 CDC Sidecar 恢复；完整商业库镜像在专项 Linux 环境准入 |

---

## 三、全栈压测硬件配置建议

按测试深度分两档，避免一开始过度采购：

| 档位 | 目标覆盖范围 | CPU | 内存 | 磁盘（空闲） | 操作系统 / 环境 | 说明 |
| :--- | :--- | :---: | :---: | :---: | :--- | :--- |
| **档位 1：日常开发机（当前已跑通）** | 全仓单测 + 真 TLS 证书 + 6 大真容器（PG 16 / MySQL 8 / Kafka 3.9 / SeaweedFS S3 / ClickHouse 24 / MongoDB 7）+ DuckDB/PyArrow/PyIceberg + 真进程强杀 + 模糊测试 | 8 核 | **16 GB**（WSL2 限 `4 GB`） | **`>= 60 GB`** | Windows 11 或 Linux + Docker | 当前日常开发机即可跑通全部本地真实集成回归 |
| **档位 2：原生 Linux 全栈压测机** | 档位 1 全部 + **真 StarRocks 2PC 容器** + **Linux `release-max` + `jemalloc` 真实 RSS 背压** + **200+ 表真 PG WAL 24h 长稳压测** + **真实公有云 S3 HTTPS 弱网准入** | **16 核**（x86_64 AVX2 / `x86-64-v3`） | **32~64 GB** | **200 GB NVMe SSD** | **原生 Ubuntu 24.04 LTS** + Docker Engine | 原生 Linux 免 WSL2 双重内存开销，直接验证 `Dockerfile`、`systemd` 模板与 `cgroup v2` 长稳 |

---

## 四、临时容器“测完自动销毁 + 零数据盘残留”硬规约

所有真实容器集成测试强制遵守以下 5 条，确保**不常驻进程、不残留匿名卷、不撑爆硬盘**：

1. **纯内存运行，禁止落盘产生匿名卷**：
   - `postgres:16-alpine` 挂载 `--tmpfs /var/lib/postgresql/data:rw,size=256m`；
   - `mysql:8.0` 挂载 `--tmpfs /var/lib/mysql:rw,size=512m`；
   - `chrislusf/seaweedfs:latest` 挂载 `--tmpfs /data:rw,size=256m`；
   - `apache/kafka:3.9.0` 挂载 `--tmpfs /tmp/kraft-combined-logs:rw,size=256m,mode=1777`；
   - `clickhouse/clickhouse-server:24-alpine` 与 `mongo:7` 同样使用 `--tmpfs` 内存数据盘。
2. **双保险强制销毁**：
   - 启动参数必带 `--rm` 和随机本地回环端口 `-p 127.0.0.1::<port>`（不暴露公网、不冲突）。
   - Rust 测试代码用 RAII `Drop` 守卫托管容器 ID：**无论测试通过、断言失败还是 panic**，`Drop` 自动执行 `docker rm -f -v <container_id>`。
3. **统一标签 + 入口脚本 `try / finally` 清理**：
   - 所有测试容器必带 `--label deltaring.ephemeral=true`。
   - `scripts/run_all_local_real_tests.ps1` 的 `finally` 块统一清扫遗留容器并校验 `containers=0, volumes=0`。
4. **本地临时文件零残留**：
   - 测试生成的 Parquet / Fjall / SlateDB 目录及 `uv` 临时缓存统一落在 `deltaring_state::ScopedTempDir`，退出作用域自动 `remove_dir_all`。
5. **Windows WSL2 资源硬封顶**：
   - 本地 `.wslconfig` 配置 `memory=4GB`、`processors=4`、`autoMemoryReclaim=gradual`、`sparseVhd=true`。平时不测容器时可直接退出 Docker Desktop，后台内存占用归 `0`。
