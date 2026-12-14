param(
    [switch]$SkipDocker,
    [switch]$SkipExternalReaders,
    [switch]$SkipBenches,
    [int]$EnduranceSecs = 15
)

$ErrorActionPreference = "Stop"
$RepoRoot = Resolve-Path (Join-Path $PSScriptRoot "..")
$Thresholds = Get-Content (Join-Path $PSScriptRoot "release_gate_thresholds.json") -Raw | ConvertFrom-Json

function Invoke-Gate {
    param([string]$Label, [scriptblock]$Action)
    Write-Host "`n================================================================" -ForegroundColor Cyan
    Write-Host "[GATE] $Label" -ForegroundColor Cyan
    Write-Host "================================================================" -ForegroundColor Cyan
    & $Action
    if ($LASTEXITCODE -ne 0) {
        throw "Release gate failed (exit=$LASTEXITCODE): $Label"
    }
}

function Count-ProdLines([string]$Path) {
    $lines = Get-Content $Path
    for ($i = 0; $i -lt $lines.Count; $i++) {
        if ($lines[$i] -match '^\s*#\[cfg\(test\)\]') { return $i }
    }
    return $lines.Count
}

Push-Location $RepoRoot
try {
    # 1. Static Architecture Invariants
    Invoke-Gate "Static Invariants (<=400L, 2 unsafe sites, 0 ring await/clock, DAG & edge tree)" {
        $srcFiles = Get-ChildItem -Recurse -File -Filter "*.rs" crates, bins | Where-Object {
            $_.FullName -match '[\\/]src[\\/]'
        }
        $over400 = @()
        $maxProd = 0
        foreach ($f in $srcFiles) {
            $prod = Count-ProdLines $f.FullName
            if ($prod -gt $maxProd) { $maxProd = $prod }
            if ($prod -gt $Thresholds.max_prod_lines_per_file) {
                $over400 += "$($f.FullName) ($prod prod lines)"
            }
        }
        Write-Host "OVER_400_COUNT=$($over400.Count) (max_prod_lines=$maxProd)"
        if ($over400.Count -gt 0) {
            $over400 | ForEach-Object { Write-Error "Exceeds 400L cap: $_" }
            exit 1
        }

        # Unsafe audit (strictly 2 allowed modules: prefetch.rs & ffi_guard.rs <= 150L)
        $unsafeSites = @()
        $unsafeBlockCount = 0
        foreach ($f in $srcFiles) {
            $lines = Get-Content $f.FullName
            $prod = Count-ProdLines $f.FullName
            $foundInFile = $false
            for ($i = 0; $i -lt $prod; $i++) {
                $l = $lines[$i]
                if ($l -match '^\s*//' -or $l -match 'forbid\(unsafe_code\)' -or $l -match 'deny\(unsafe_code\)') { continue }
                if ($l -match '\bunsafe\s*\{' -or $l -match '\bunsafe\s+fn\b' -or $l -match '\bunsafe\s+impl\b') {
                    $foundInFile = $true
                    $unsafeBlockCount++
                }
            }
            if ($foundInFile) {
                $rel = $f.FullName.Substring($RepoRoot.Path.Length + 1).Replace('\', '/')
                $unsafeSites += @{ Path = $rel; Lines = $prod }
            }
        }
        Write-Host "UNSAFE_SITE_FILES=$($unsafeSites.Count) UNSAFE_BLOCKS=$unsafeBlockCount"
        $allowedUnsafe = @("crates/deltaring-state/src/prefetch.rs", "crates/deltaring-wasm/src/ffi_guard.rs")
        foreach ($s in $unsafeSites) {
            Write-Host "  unsafe site: $($s.Path) ($($s.Lines)L)"
            if ($allowedUnsafe -notcontains $s.Path -or $s.Lines -gt 150) {
                throw "Disallowed or oversized unsafe site: $($s.Path) ($($s.Lines)L)"
            }
        }
        if ($unsafeSites.Count -ne $Thresholds.max_unsafe_files -or $unsafeBlockCount -ne $Thresholds.max_unsafe_blocks) {
            throw "Expected $($Thresholds.max_unsafe_files) unsafe files / $($Thresholds.max_unsafe_blocks) blocks, got $($unsafeSites.Count) / $unsafeBlockCount"
        }

        # Ring determinism audit: zero .await / SystemTime::now / Instant::now
        $ringFiles = Get-ChildItem -Recurse -File -Filter "*.rs" crates/deltaring-ring/src
        $ringHits = @()
        foreach ($f in $ringFiles) {
            $lines = Get-Content $f.FullName
            $prod = Count-ProdLines $f.FullName
            for ($i = 0; $i -lt $prod; $i++) {
                $l = $lines[$i]
                if ($l -match '^\s*//') { continue }
                if ($l -match '\.await\b|SystemTime::now|Instant::now') {
                    $ringHits += "$($f.Name):$($i+1): $l"
                }
            }
        }
        Write-Host "RING_FORBIDDEN_HITS=$($ringHits.Count)"
        if ($ringHits.Count -gt 0) {
            $ringHits | ForEach-Object { Write-Error $_ }
            exit 1
        }

        # Single locked Arrow/Parquet/DataFusion/object_store stack check
        $dupOut = cargo tree -d --workspace --all-features
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        $coreSplits = $dupOut | Select-String -Pattern '^(arrow-|parquet |datafusion-|object_store )'
        Write-Host "CORE_SPLITS=$(($coreSplits | Measure-Object).Count)"
        if (($coreSplits | Measure-Object).Count -gt 0) {
            $coreSplits | ForEach-Object { Write-Error "Core crate split: $_" }
            exit 1
        }

        # Edge deltaringd --no-default-features forbidden dependency tree check
        $edgeTree = cargo tree -p deltaringd --no-default-features --edges normal
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        $edgeForbidden = $edgeTree | Select-String -Pattern 'deltaring-gateway|tokio |datafusion-|tonic |arrow-flight|deltaring-mongo-sidecar'
        Write-Host "EDGE_FORBIDDEN_COUNT=$(($edgeForbidden | Measure-Object).Count)"
        if (($edgeForbidden | Measure-Object).Count -gt 0) {
            $edgeForbidden | ForEach-Object { Write-Error "Forbidden edge dep: $_" }
            exit 1
        }
        $global:LASTEXITCODE = 0
    }

    # 2. Strict Clippy (Workspace All-Features + Edge No-Default-Features)
    Invoke-Gate "Cargo Clippy (Workspace --all-features + Edge --no-default-features)" {
        cargo clippy -j 2 --workspace --all-targets --all-features -- -D warnings
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        cargo clippy -j 2 -p deltaringd --no-default-features --all-targets -- -D warnings
    }

    # 3. Full Workspace Unit & Tier-1 Integration Tests
    Invoke-Gate "Cargo Test (--workspace --all-features)" {
        cargo test -j 2 --workspace --all-features
    }

    # 4. Release-Edge Binary Size Budget (< 25 MB deltaringd, < 10 MB mongo sidecar) + --self-check
    Invoke-Gate "Release-Edge Binaries (<25 MB deltaringd + --self-check, <10 MB mongo-sidecar)" {
        cargo build -j 2 -p deltaringd --profile release-edge --no-default-features
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        cargo build -j 2 -p deltaring-mongo-sidecar --profile release-edge
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

        $exeSuffix = if ($IsWindows -or $env:OS -eq "Windows_NT") { ".exe" } else { "" }
        $daemonBin = Join-Path $RepoRoot "target/release-edge/deltaringd$exeSuffix"
        $mongoBin = Join-Path $RepoRoot "target/release-edge/deltaring-mongo-sidecar$exeSuffix"
        $daemonBytes = (Get-Item $daemonBin).Length
        $mongoBytes = (Get-Item $mongoBin).Length
        Write-Host ("EDGE_DELTARINGD_BYTES={0} ({1:N2} MB < 25 MB)" -f $daemonBytes, ($daemonBytes / 1MB))
        Write-Host ("EDGE_MONGO_SIDECAR_BYTES={0} ({1:N2} MB < 10 MB)" -f $mongoBytes, ($mongoBytes / 1MB))
        if ($daemonBytes -ge $Thresholds.max_edge_deltaringd_bytes) {
            throw "deltaringd edge binary exceeded 25 MB red-line: $daemonBytes bytes"
        }
        if ($mongoBytes -ge $Thresholds.max_edge_mongo_sidecar_bytes) {
            throw "deltaring-mongo-sidecar exceeded 10 MB budget: $mongoBytes bytes"
        }
        $scOut = & $daemonBin --self-check
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        Write-Host "SELF_CHECK: $scOut"
        if ($scOut -notmatch 'FrameEnvelope=64B' -or $scOut -notmatch 'phase4_ok=true') {
            throw "Unexpected --self-check output: $scOut"
        }
        $global:LASTEXITCODE = 0
    }

    # 5. T5 Release Benchmarks & Regression Floors
    if (-not $SkipBenches) {
        Invoke-Gate "T5 Release Benchmarks (phase0_gates + connector_stage2_bench)" {
            $tol = [double]$Thresholds.regression_tolerance_factor
            $p0Out = cargo bench -j 2 -p deltaring-ring --bench phase0_gates
            if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
            $p0Text = $p0Out -join "`n"
            Write-Host $p0Text
            if ($p0Text -notmatch 'FrameEnvelope=64B' -or $p0Text -notmatch '100% MATCH') {
                throw "phase0_gates Gate 0.1/0.2 invariant missing"
            }
            if ($p0Text -match 'P99=([0-9.]+) us') {
                $p99 = [double]$Matches[1]
                if ($p99 -gt [double]$Thresholds.phase0_gates.ring_p99_us_max) {
                    throw "Gate 0.3 P99 regression: $p99 us > $($Thresholds.phase0_gates.ring_p99_us_max) us"
                }
            } else { throw "Could not parse Gate 0.3 P99 latency" }
            if ($p0Text -match 'CoW Mem Overhead=([0-9.]+)%') {
                $cow = [double]$Matches[1]
                if ($cow -gt [double]$Thresholds.phase0_gates.cow_mem_overhead_pct_max) {
                    throw "Gate 0.3 CoW overhead regression: $cow% > $($Thresholds.phase0_gates.cow_mem_overhead_pct_max)%"
                }
            } else { throw "Could not parse Gate 0.3 CoW overhead" }
            if ($p0Text -match 'DeltaRing=([0-9.]+) M rows/s') {
                $vwap = [double]$Matches[1]
                $floor = [double]$Thresholds.phase0_gates.vwap_1m_mrows_s_floor * $tol
                if ($vwap -lt $floor) {
                    throw "Gate 0.4 VWAP regression: $vwap < $floor M rows/s"
                }
            } else { throw "Could not parse Gate 0.4 VWAP throughput" }

            $c2Out = cargo bench -j 2 -p deltaring-connectors --bench connector_stage2_bench
            if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
            $c2Text = $c2Out -join "`n"
            Write-Host $c2Text
            $checks = @(
                @{ Key = 'BENCH_PATH_A_ZERO_SPLICE'; Floor = [double]$Thresholds.connector_stage2_bench.path_a_zero_splice_mrows_s_floor * $tol },
                @{ Key = 'BENCH_PATH_B_ORDERED_OP'; Floor = [double]$Thresholds.connector_stage2_bench.path_b_ordered_op_mrows_s_floor * $tol },
                @{ Key = 'BENCH_PATH_C_VNODE_COMPACT'; Floor = [double]$Thresholds.connector_stage2_bench.path_c_vnode_compact_mrows_s_floor * $tol },
                @{ Key = 'BENCH_FINGERPRINT_32768'; Floor = [double]$Thresholds.connector_stage2_bench.fingerprint_32768_mrows_s_floor * $tol }
            )
            foreach ($chk in $checks) {
                if ($c2Text -match "$($chk.Key):.*throughput_mrows_s=([0-9.]+)") {
                    $val = [double]$Matches[1]
                    if ($val -lt $chk.Floor) {
                        throw "T5 regression on $($chk.Key): $val < $($chk.Floor) M rows/s"
                    }
                } else {
                    throw "Could not parse $($chk.Key) throughput"
                }
            }
            $global:LASTEXITCODE = 0
        }
    }

    # 6. T4 Sustained Endurance Stress (--release)
    Invoke-Gate "T4 Sustained Endurance Stress (DELTARING_ENDURANCE_SECS=$EnduranceSecs)" {
        $prev = $env:DELTARING_ENDURANCE_SECS
        try {
            $env:DELTARING_ENDURANCE_SECS = "$EnduranceSecs"
            cargo test -j 2 --release -p deltaring-connectors --all-features --test real_t4_endurance_stress -- --nocapture
        } finally {
            $env:DELTARING_ENDURANCE_SECS = $prev
        }
    }

    # 7. Full Local Real Test Matrix (Tier-1 + Live Docker PG16/MySQL8/Kafka3.9/SeaweedFS/ClickHouse24/MongoDB7)
    Invoke-Gate "Tier-1 & Tier-2 Live Real Test Suite (run_all_local_real_tests.ps1)" {
        $splat = @{}
        if ($SkipDocker) { $splat['SkipDocker'] = $true }
        if ($SkipExternalReaders) { $splat['SkipExternalReaders'] = $true }
        & (Join-Path $PSScriptRoot "run_all_local_real_tests.ps1") @splat
    }

    Write-Host "`n[RELEASE GATES PASSED] All static, clippy, edge, T5 bench, T4 endurance & E2E gates green!" -ForegroundColor Green
} finally {
    Pop-Location
}
