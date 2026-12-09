param(
    [switch]$SkipDocker,
    [switch]$SkipExternalReaders
)

$ErrorActionPreference = "Stop"
$RepoRoot = Resolve-Path (Join-Path $PSScriptRoot "..")
$env:Path = [System.Environment]::GetEnvironmentVariable("Path", "Machine") + ";" + [System.Environment]::GetEnvironmentVariable("Path", "User")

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
    Invoke-Step "Real OS Subprocess ipc_sidecar Binary Pipe" {
        cargo test -p deltaring-connector --all-features --test real_ipc_sidecar_subprocess -- --nocapture
    }
    Invoke-Step "Real OS Child::kill() Crash Recovery (Parquet + Fjall)" {
        cargo test -p deltaring-ring --all-features --test real_subprocess_sigkill_recovery -- --nocapture
    }
    Invoke-Step "Real On-Disk LocalFileSystem SlateDbStateStore Recovery" {
        cargo test -p deltaring-state --all-features --test real_slatedb_local_fs_recovery -- --nocapture
    }
    Invoke-Step "Real ADBC Statement/Sink + Real HTTP/1.1 StarRocks 2PC + Real HTTP AsyncBatch" {
        cargo test -p deltaring-connectors --all-features --test real_adbc_starrocks_async_http -- --nocapture
    }
    Invoke-Step "Deterministic Parser Fuzz Resilience (deltaring-connectors, deltaring-gateway & deltaring-plan)" {
        cargo test -p deltaring-connectors --all-features --test parser_fuzz_resilience -- --nocapture
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        cargo test -p deltaring-gateway --all-features --test gateway_fuzz_resilience -- --nocapture
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        cargo test -p deltaring-plan --all-features --test parser_fuzz_resilience -- --nocapture
    }
    Invoke-Step "Real OS Subprocess deltaringd CLI & Live TCP Control Plane" {
        cargo test -p deltaringd --all-features --test real_deltaringd_e2e -- --nocapture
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
        Invoke-Step "Real PostgreSQL 16 All 58 Types & Anomalies -> Iceberg v2 -> PyIceberg/PyArrow/DuckDB" {
            cargo test -p deltaring-connectors --all-features --test real_pg16_all_types_and_anomalies -- --ignored --nocapture --test-threads=1
        }
        Invoke-Step "Real PostgreSQL 16 Complex S3 Pipeline, 2&3-Table Fjall Join, Offline Parity & Whole-DB Sync" {
            cargo test -p deltaringd --all-features --test real_pg16_complex_join_offline_wholedb -- --ignored --nocapture --test-threads=1
        }
        Invoke-Step "Real PostgreSQL 16 Offline Auto-Create (incl. Empty Table), Multi-Round DDL Evolution & Iceberg/StarRocks/Doris Sink Swap" {
            cargo test -p deltaring-connectors --all-features --test real_pg16_offline_auto_ddl_and_sink_swap -- --ignored --nocapture --test-threads=1
        }
        Invoke-Step "Real psql 16 Client -> Live deltaringd --serve-pg Subprocess" {
            cargo test -p deltaringd --all-features --test real_deltaringd_e2e -- --ignored --nocapture --test-threads=1
        }
        Invoke-Step "Real SeaweedFS S3 -> CloudIcebergV2Committer (chrislusf/seaweedfs tmpfs)" {
            cargo test -p deltaring-connectors --all-features --test real_s3_iceberg_v2 -- --ignored --nocapture --test-threads=1
        }
        Invoke-Step "Real SeaweedFS S3 -> SlateDbStateStore (chrislusf/seaweedfs tmpfs)" {
            cargo test -p deltaring-state --all-features --test real_s3_slatedb -- --ignored --nocapture --test-threads=1
        }
        Invoke-Step "Real Apache Kafka 3.9.0 KRaft Broker -> kafka_port (apache/kafka:3.9.0 tmpfs)" {
            cargo test -p deltaring-connectors --all-features --test real_kafka_broker_port -- --ignored --nocapture --test-threads=1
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
    Cleanup-EphemeralContainers
    Pop-Location
}
