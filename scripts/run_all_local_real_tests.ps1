param(
    [switch]$SkipDocker,
    [switch]$SkipExternalReaders
)

$ErrorActionPreference = "Stop"
$RepoRoot = Resolve-Path (Join-Path $PSScriptRoot "..")
if ($IsWindows -or $env:OS -eq "Windows_NT") {
    $regEntries = @(
        [System.Environment]::GetEnvironmentVariable("Path", "Machine"),
        [System.Environment]::GetEnvironmentVariable("Path", "User")
    ) -join ";" -split ";" | Where-Object { $_ -and $_.Trim() }
    $curEntries = @($env:Path -split ";" | Where-Object { $_ -and $_.Trim() })
    $missing = @($regEntries | Where-Object { $curEntries -notcontains $_ })
    if ($missing.Count -gt 0) {
        $env:Path = ($curEntries + $missing) -join ";"
    }
}

function Invoke-Step {
    param(
        [string]$Label,
        [scriptblock]$Action
    )
    Write-Host "`n================================================================" -ForegroundColor Cyan
    Write-Host "[RUN] $Label" -ForegroundColor Cyan
    Write-Host "================================================================" -ForegroundColor Cyan
    & $Action
    if ($LASTEXITCODE -ne 0) {
        throw "Step failed ($LASTEXITCODE): $Label"
    }
}

function Cleanup-EphemeralContainers {
    $dockerCmd = Get-Command docker -ErrorAction SilentlyContinue
    if (-not $dockerCmd) { return }
    $ids = docker ps -aq --filter "label=deltaring.ephemeral=true" 2>$null
    if ($ids) {
        Write-Host "[cleanup] Removing leftover ephemeral containers..." -ForegroundColor Yellow
        foreach ($id in $ids) {
            if ($id.Trim()) {
                docker rm -f -v $id.Trim() | Out-Null
            }
        }
    }
    $c = (docker ps -aq --filter "label=deltaring.ephemeral=true" 2>$null | Measure-Object).Count
    $v = (docker volume ls -q 2>$null | Measure-Object).Count
    Write-Host "[cleanup] Verified ephemeral containers=$c, docker volumes=$v" -ForegroundColor Green
}

Push-Location $RepoRoot
try {
    # 1. Offline real subprocess, real disk, real HTTP TCP, and deterministic fuzzing suites
    # Use --all-features consistently so Cargo reuses a single compiled hash set in target/debug/deps.
    Invoke-Step "Real OS Subprocess ipc_sidecar Binary Pipe & Fjall VOQ Disk Spill/FIFO" {
        cargo test -p deltaring-connector --all-features --test real_ipc_sidecar_subprocess -- --nocapture
        if ($LASTEXITCODE -ne 0) { return }
        cargo test -p deltaring-connector --all-features --test real_voq_disk_spill_and_fifo -- --nocapture
    }
    Invoke-Step "Real OS Child::kill() Crash Recovery & Checkpoint Bounds / Atomic I/O (Parquet + Fjall)" {
        cargo test -p deltaring-ring --all-features --test real_subprocess_sigkill_recovery -- --nocapture
        if ($LASTEXITCODE -ne 0) { return }
        cargo test -p deltaring-ring --all-features --test real_checkpoint_bounds_and_atomic_io -- --nocapture
    }
    Invoke-Step "Real On-Disk LocalFileSystem SlateDbStateStore Recovery" {
        cargo test -p deltaring-state --all-features --test real_slatedb_local_fs_recovery -- --nocapture
    }
    Invoke-Step "Real ADBC + HTTP/1.1 StarRocks 2PC + HTTP AsyncBatch + TCP Blackhole Timeouts + Stream Format Codecs + Real TLS E2E" {
        cargo test -p deltaring-connectors --all-features --test real_adbc_starrocks_async_http -- --nocapture
        if ($LASTEXITCODE -ne 0) { return }
        cargo test -p deltaring-connectors --all-features --test real_tcp_blackhole_timeouts -- --nocapture
        if ($LASTEXITCODE -ne 0) { return }
        cargo test -p deltaring-connectors --all-features --test real_stream_formats_codecs -- --nocapture
        if ($LASTEXITCODE -ne 0) { return }
        cargo test -p deltaring-connectors --all-features --test real_tls_e2e -- --nocapture
    }
    Invoke-Step "Deterministic Parser Fuzz Resilience (deltaring-connectors, deltaring-gateway & deltaring-plan)" {
        cargo test -p deltaring-connectors --all-features --test parser_fuzz_resilience -- --nocapture
        if ($LASTEXITCODE -ne 0) { return }
        cargo test -p deltaring-gateway --all-features --test gateway_fuzz_resilience -- --nocapture
        if ($LASTEXITCODE -ne 0) { return }
        cargo test -p deltaring-plan --all-features --test parser_fuzz_resilience -- --nocapture
    }
    Invoke-Step "Real OS Subprocess deltaringd CLI, Self-Check, Single-Job Run/Recovery & Examples YAML Validation" {
        cargo test -p deltaringd --all-features --test real_deltaringd_e2e -- --nocapture
        if ($LASTEXITCODE -ne 0) { return }
        cargo test -p deltaringd --all-features --test real_deltaringd_run_e2e -- --nocapture
        if ($LASTEXITCODE -ne 0) { return }
        cargo test -p deltaring-cli --all-features --test real_deltaring_cli_run_compile_e2e -- --nocapture
        if ($LASTEXITCODE -ne 0) { return }
        cargo test -p deltaring-cli --all-features --test examples_yaml_validate -- --nocapture
    }
    Invoke-Step "Real M1-Full Core & Commercial C1 E2E (dry-run/diff, B2 parallel/retry/recover, DLQ Parquet, Obs/Doctor/Sidecar, C1 Reconcile/Repair)" {
        cargo test -p deltaring-cli --all-features --test real_cli_dry_run_and_diff_e2e -- --nocapture
        if ($LASTEXITCODE -ne 0) { return }
        cargo test -p deltaring-cli --all-features --test real_b2_parallel_retry_recover_e2e -- --nocapture
        if ($LASTEXITCODE -ne 0) { return }
        cargo test -p deltaring-cli --all-features --test real_dlq_parquet_replay_e2e -- --nocapture
        if ($LASTEXITCODE -ne 0) { return }
        cargo test -p deltaring-cli --all-features --test real_observability_doctor_sidecar_e2e -- --nocapture
        if ($LASTEXITCODE -ne 0) { return }
        cargo test -p deltaring-cli --all-features --test real_c1_reconcile_and_hot_repair_e2e -- --nocapture
    }
    Invoke-Step "Real M2 Slice-1 Core Compute, State Lifecycle, Wasm ABI v2 & Commercial C2 Privacy" {
        cargo test -p deltaring-ring --all-features --test m2_checkpoint_gc_and_preflight -- --nocapture
        if ($LASTEXITCODE -ne 0) { return }
        cargo test -p deltaring-plan --all-features --test m2_sql_stateful_and_expr --test m2_privacy_c2 -- --nocapture
        if ($LASTEXITCODE -ne 0) { return }
        cargo test -p deltaring-wasm --all-features --test m2_wasm_abi_v2 -- --nocapture
        if ($LASTEXITCODE -ne 0) { return }
        cargo test -p deltaring-connector --all-features --test m2_resource_guard_and_reaper -- --nocapture
    }
    Invoke-Step "Real M2 Slice-2 Lakehouse REST/Files/Hidden-Partitions, StarRocks HA & Commercial C4 Compactor CLI" {
        cargo test -p deltaring-connectors --all-features --test m2_lakehouse_olap_and_c4_real -- --nocapture
        if ($LASTEXITCODE -ne 0) { return }
        cargo test -p deltaring-cli --all-features --test real_m2_c4_compact_cli_e2e -- --nocapture
    }
    Invoke-Step "Real M3 Slice-1 Oracle/MSSQL ADBC Isolation, Chunked LOB DLQ & OS Child CDC Sidecar Recovery" {
        cargo test -p deltaring-connectors --all-features --test real_oracle_mssql_adbc_sidecar_e2e -- --nocapture
    }
    Invoke-Step "Real M3 Slice-2 P4 HTTP Callout, Commercial C3 Shadow Diff CLI & T4 Endurance Stress" {
        cargo test -p deltaring-connectors --all-features --test real_http_callout_e2e -- --nocapture
        if ($LASTEXITCODE -ne 0) { return }
        cargo test -p deltaring-cli --all-features --test real_c3_shadow_diff_e2e -- --nocapture
        if ($LASTEXITCODE -ne 0) { return }
        cargo test -p deltaring-connectors --all-features --test real_t4_endurance_stress -- --nocapture
    }

    # 2. Sequential ephemeral Docker container tests (single container at a time, tmpfs-only)
    if (-not $SkipDocker) {
        docker info | Out-Null
        if ($LASTEXITCODE -ne 0) {
            throw "Docker daemon is not running. Start Docker Desktop or pass -SkipDocker."
        }

        Invoke-Step "Real PostgreSQL 16 WAL Logical Replication (postgres:16-alpine tmpfs)" {
            cargo test -p deltaring-connectors --all-features --test real_pg16_logical_replication -- --ignored --nocapture --test-threads=1
        }
        Invoke-Step "Real PostgreSQL 16 Stage-2 101-Table VOQ Async DDL, Skewed Cursor Splits, Equality Delete, Prepared 2PC & VNode Tamper" {
            cargo test -p deltaring-connectors --all-features --test real_pg16_stage2_voq_skew_fingerprint_and_bidirectional -- --ignored --nocapture --test-threads=1
        }
        Invoke-Step "Real PostgreSQL 16 All 58 Types & Anomalies -> Iceberg v2 -> PyIceberg/PyArrow/DuckDB" {
            cargo test -p deltaring-connectors --all-features --test real_pg16_all_types_and_anomalies -- --ignored --nocapture --test-threads=1
        }
        Invoke-Step "Real PostgreSQL 16 Complex S3 Pipeline, 2&3-Table Fjall Join, Offline Parity & Whole-DB Sync" {
            cargo test -p deltaringd --all-features --test real_pg16_complex_join_offline_wholedb -- --ignored --nocapture --test-threads=1
        }
        Invoke-Step "Real PostgreSQL 16 Offline Auto-Create (incl. Empty Table), Multi-Round DDL Evolution & Iceberg/StarRocks/Doris Sink Swap" {
            cargo test -p deltaring-connectors --all-features --test real_pg16_offline_auto_ddl_and_sink_swap -- --ignored --nocapture --test-threads=1
        }
        Invoke-Step "Real PostgreSQL 16 Single-Job deltaringd run & Production Edge E2E (SCRAM/MD5, pgoutput v2, partitions, heartbeat)" {
            cargo test -p deltaringd --all-features --test real_pg16_job_run_e2e -- --ignored --nocapture --test-threads=1
            if ($LASTEXITCODE -ne 0) { return }
            cargo test -p deltaring-connectors --all-features --test real_pg16_prod_edge_e2e -- --ignored --nocapture --test-threads=1
            if ($LASTEXITCODE -ne 0) { return }
            cargo test -p deltaringd --all-features --test real_pg16_m2_gc_and_c2_guard -- --ignored --nocapture --test-threads=1
        }
        Invoke-Step "Real MySQL 8.0 Binlog GTID, XA 2PC, Production Edge E2E (Zstd, shadow/RENAME, failover) & Single-Job deltaringd run" {
            cargo test -p deltaring-connectors --all-features --test real_mysql8_binlog_gtid_and_xa_sink -- --ignored --nocapture --test-threads=1
            if ($LASTEXITCODE -ne 0) { return }
            cargo test -p deltaring-connectors --all-features --test real_mysql8_prod_edge_e2e -- --ignored --nocapture --test-threads=1
            if ($LASTEXITCODE -ne 0) { return }
            cargo test -p deltaringd --all-features --test real_mysql8_job_run_e2e -- --ignored --nocapture --test-threads=1
        }
        Invoke-Step "Real Cross-DB PostgreSQL 16 <-> MySQL 8.0 Bidirectional Chaos & N x M Reconcile" {
            cargo test -p deltaring-connectors --all-features --test real_stage4_cross_db_pg16_mysql8_chaos -- --ignored --nocapture --test-threads=1
        }
        Invoke-Step "Real SeaweedFS S3 -> Production SyncIcebergV2Committer & M2 Sync SigV4/Files/Hidden-Partitions/C4 Compact (chrislusf/seaweedfs tmpfs)" {
            cargo test -p deltaring-connectors --all-features --test real_s3_iceberg_v2 -- --ignored --nocapture --test-threads=1
            if ($LASTEXITCODE -ne 0) { return }
            cargo test -p deltaring-connectors --all-features --test real_seaweedfs_s3_m2_e2e -- --ignored --nocapture --test-threads=1
        }
        Invoke-Step "Real ClickHouse 24 Native ArrowStream, Collapsing/Versioned/Replacing MergeTree, Dedup & C1 Reconcile (clickhouse/clickhouse-server:24-alpine tmpfs)" {
            cargo test -p deltaring-connectors --all-features --test real_clickhouse24_m2_e2e -- --ignored --nocapture --test-threads=1
        }
        Invoke-Step "Real SeaweedFS S3 -> SlateDbStateStore (chrislusf/seaweedfs tmpfs)" {
            cargo test -p deltaring-state --all-features --test real_s3_slatedb -- --ignored --nocapture --test-threads=1
        }
        Invoke-Step "Real Apache Kafka 3.9.0 KRaft Broker -> kafka_port & Production Kafka Source/Sink E2E (apache/kafka:3.9.0 tmpfs)" {
            cargo test -p deltaring-connectors --all-features --test real_kafka_broker_port -- --ignored --nocapture --test-threads=1
            if ($LASTEXITCODE -ne 0) { return }
            cargo test -p deltaring-connectors --all-features --test real_kafka_source_sink_e2e -- --ignored --nocapture --test-threads=1
        }
        Invoke-Step "Real MongoDB 7 Standalone Official-Driver Sidecar (SCRAM-SHA-256, Mixed _id Splits, _overflow_json, Change Streams, --doctor & C1 Repair, mongo:7 tmpfs)" {
            cargo build -p deltaring-mongo-sidecar
            if ($LASTEXITCODE -ne 0) { return }
            cargo test -p deltaring-mongo-sidecar --all-features --test real_mongo7_sidecar_e2e -- --ignored --nocapture --test-threads=1
        }
    }

    # 3. External C++ Parquet / Iceberg reader interoperability check (DuckDB + PyArrow via ephemeral uv cache)
    if (-not $SkipExternalReaders) {
        Invoke-Step "Real External Readers (DuckDB + PyArrow) Parquet & Iceberg Interop" {
            cargo test -p deltaring-connectors --all-features --test real_external_parquet_iceberg_interop -- --ignored --nocapture --test-threads=1
        }
    }

    Write-Host "`n[ALL PASSED] All local real integration tests completed cleanly!" -ForegroundColor Green
} finally {
    if (-not $SkipDocker) {
        Cleanup-EphemeralContainers
    }
    Pop-Location
}
