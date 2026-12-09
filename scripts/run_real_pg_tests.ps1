# Runs real Docker PostgreSQL 16 integration tests + real psql -> deltaringd E2E tests
# with guaranteed ephemeral container and volume cleanup (`try / finally`).

$ErrorActionPreference = "Stop"

# Refresh PATH so newly installed Docker Desktop CLI is always visible.
$env:Path = [System.Environment]::GetEnvironmentVariable("Path", "Machine") + ";" +
            [System.Environment]::GetEnvironmentVariable("Path", "User")

function Cleanup-EphemeralContainers {
    $ids = docker ps -aq --filter "label=deltaring.ephemeral=true" 2>$null
    if ($ids) {
        docker rm -f -v $ids 2>$null | Out-Null
    }
    $leftC = (docker ps -aq --filter "label=deltaring.ephemeral=true" 2>$null | Measure-Object).Count
    $leftV = (docker volume ls -q 2>$null | Measure-Object).Count
    Write-Host "[cleanup] ephemeral containers=$leftC, docker volumes=$leftV"
}

docker info --format "Docker {{.ServerVersion}} (Mem={{.MemTotal}}, CPUs={{.NCPU}})"
if ($LASTEXITCODE -ne 0) {
    Write-Error "Docker daemon is not running. Start Docker Desktop first."
    exit 1
}

try {
    Write-Host "`n=== [1/2] Real PostgreSQL 16 Logical Replication (WAL -> DBLog -> ALP Parquet) ==="
    cargo test -p deltaring-connectors --test real_pg16_logical_replication -- --ignored --nocapture --test-threads=1
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

    Write-Host "`n=== [2/3] Real Stage-2 101-Table VOQ Async DDL + 15k Skewed Splits + Iceberg Equality Delete + PG 2PC + VNode Tamper ==="
    cargo test -p deltaring-connectors --test real_pg16_stage2_voq_skew_fingerprint_and_bidirectional -- --ignored --nocapture --test-threads=1
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

    Write-Host "`n=== [3/3] Real deltaringd Subprocess + Live psql 16 PG Wire E2E ==="
    cargo test -p deltaringd --features control-plane --test real_deltaringd_e2e -- --include-ignored --nocapture --test-threads=1
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

    Write-Host "`nALL REAL POSTGRESQL 16 INTEGRATION TESTS PASSED."
} finally {
    Cleanup-EphemeralContainers
}
