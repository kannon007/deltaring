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

function Assert-NoForbiddenDeps {
    param(
        [string]$Label,
        [string[]]$CargoArgs,
        [string]$ForbiddenPattern
    )
    $treeOut = & cargo @CargoArgs
    if ($LASTEXITCODE -ne 0) {
        throw "cargo $($CargoArgs -join ' ') failed ($LASTEXITCODE) while checking $Label"
    }
    $hits = $treeOut | Select-String -Pattern $ForbiddenPattern
    $count = ($hits | Measure-Object).Count
    Write-Host "DEP_GUARD[$Label]=$count"
    if ($count -gt 0) {
        $hits | ForEach-Object { Write-Error "Forbidden dep in ${Label}: $_" }
        throw "Forbidden dep(s) detected in $Label (count=$count)"
    }
}

Push-Location $RepoRoot
try {
    # 1. Static Architecture & Dependency Invariants
    Invoke-Gate "Static Invariants (<=400L, 2 unsafe sites, 0 ring await/clock, DAG & dep guards)" {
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
            $over400 | ForEach-Object { Write-Error "Exceeds $($Thresholds.max_prod_lines_per_file)L cap: $_" }
            throw "Found $($over400.Count) file(s) exceeding $($Thresholds.max_prod_lines_per_file) prod lines"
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
            throw "Found $($ringHits.Count) forbidden await/clock hit(s) in deltaring-ring"
        }

        # Single locked Arrow/Parquet/DataFusion/object_store stack check
        $dupOut = cargo tree -d --workspace --all-features
        if ($LASTEXITCODE -ne 0) { return }
        $coreSplits = $dupOut | Select-String -Pattern '^(arrow-|parquet |datafusion-|object_store )'
        Write-Host "CORE_SPLITS=$(($coreSplits | Measure-Object).Count)"
        if (($coreSplits | Measure-Object).Count -gt 0) {
            $coreSplits | ForEach-Object { Write-Error "Core crate split: $_" }
            throw "Core columnar crate version split detected"
        }

        # Global workspace --all-features forbidden dependency guard
        $allTree = cargo tree --prefix none --workspace --all-features
        if ($LASTEXITCODE -ne 0) { return }
        $forbiddenAll = $allTree | Select-String -Pattern '^(aws-lc-rs|aws-lc-sys|openssl-sys|rdkafka-sys|tonic|arrow-flight) '
        Write-Host "FORBIDDEN_ALL=$(($forbiddenAll | Measure-Object).Count)"
        if (($forbiddenAll | Measure-Object).Count -gt 0) {
            $forbiddenAll | ForEach-Object { Write-Error "Forbidden workspace dep: $_" }
            throw "Forbidden workspace dependency detected"
        }

        # Strict zero tokio/mongodb/tonic/arrow-flight normal-dep guard on core/connector/gateway & non-SQL daemon
        $noTokioPattern = '^(tokio|mongodb|tonic|arrow-flight) '
        foreach ($pkg in @("deltaring-core", "deltaring-ring", "deltaring-connector", "deltaring-connectors", "deltaring-gateway")) {
            Assert-NoForbiddenDeps -Label "$pkg(normal)" `
                -CargoArgs @("tree", "--prefix", "none", "-p", $pkg, "-e", "normal") `
                -ForbiddenPattern $noTokioPattern
        }
        Assert-NoForbiddenDeps -Label "deltaringd(wasm-jit,callout)" `
            -CargoArgs @("tree", "--prefix", "none", "-p", "deltaringd", "--no-default-features", "--features", "wasm-jit,callout", "-e", "normal") `
            -ForbiddenPattern $noTokioPattern

        # Strict zero mongodb/tonic/arrow-flight normal-dep guard on default full-speed binaries
        $noMongoPattern = '^(mongodb|tonic|arrow-flight) '
        foreach ($binPkg in @("deltaringd", "deltaring-cli")) {
            Assert-NoForbiddenDeps -Label "$binPkg(default)" `
                -CargoArgs @("tree", "--prefix", "none", "-p", $binPkg, "-e", "normal") `
                -ForbiddenPattern $noMongoPattern
        }
        $global:LASTEXITCODE = 0
    }

    # 2. Strict Clippy (Workspace All-Features + Non-SQL Daemon Feature Set)
    Invoke-Gate "Cargo Clippy (Workspace --all-features + deltaringd --no-default-features --features wasm-jit,callout)" {
        cargo clippy -j 2 --workspace --all-targets --all-features -- -D warnings
        if ($LASTEXITCODE -ne 0) { return }
        cargo clippy -j 2 -p deltaringd --no-default-features --features wasm-jit,callout --all-targets -- -D warnings
    }

    # 3. Full Workspace Unit & Tier-1 Integration Tests
    Invoke-Gate "Cargo Test (--workspace --all-features)" {
        cargo test -j 2 --workspace --all-features
    }

    # 4. Unified Maximum-Speed Release Binaries (--profile release-max) + --self-check
    Invoke-Gate "Release-Max Binaries (deltaringd + deltaring + deltaring-mongo-sidecar) & --self-check" {
        foreach ($pkg in @("deltaringd", "deltaring-cli", "deltaring-mongo-sidecar")) {
            cargo build -j 2 --profile release-max -p $pkg
            if ($LASTEXITCODE -ne 0) { return }
        }

        $exeSuffix = if ($IsWindows -or $env:OS -eq "Windows_NT") { ".exe" } else { "" }
        $daemonBin = Join-Path $RepoRoot "target/release-max/deltaringd$exeSuffix"
        $cliBin = Join-Path $RepoRoot "target/release-max/deltaring$exeSuffix"
        $mongoBin = Join-Path $RepoRoot "target/release-max/deltaring-mongo-sidecar$exeSuffix"
        foreach ($b in @($daemonBin, $cliBin, $mongoBin)) {
            if (-not (Test-Path $b)) { throw "Missing release-max binary: $b" }
        }
        $daemonBytes = (Get-Item $daemonBin).Length
        $cliBytes = (Get-Item $cliBin).Length
        $mongoBytes = (Get-Item $mongoBin).Length
        Write-Host ("RELEASE_MAX_DELTARINGD_BYTES={0} ({1:N2} MiB)" -f $daemonBytes, ($daemonBytes / 1MB))
        Write-Host ("RELEASE_MAX_DELTARING_CLI_BYTES={0} ({1:N2} MiB)" -f $cliBytes, ($cliBytes / 1MB))
        Write-Host ("RELEASE_MAX_MONGO_SIDECAR_BYTES={0} ({1:N2} MiB)" -f $mongoBytes, ($mongoBytes / 1MB))

        $expectedEnvelope = "FrameEnvelope=$($Thresholds.phase0_gates.frame_envelope_bytes)B"
        $scOut = & $daemonBin --self-check
        if ($LASTEXITCODE -ne 0) { return }
        Write-Host "SELF_CHECK: $scOut"
        if ($scOut -notmatch [regex]::Escape($expectedEnvelope) -or $scOut -notmatch 'phase4_ok=true') {
            throw "Unexpected --self-check output: $scOut"
        }
        $verOut = & $cliBin --version
        if ($LASTEXITCODE -ne 0) { return }
        Write-Host "CLI_VERSION: $verOut"
        $prevEap = $ErrorActionPreference
        try {
            $ErrorActionPreference = "Continue"
            $mongoVerOut = (& $mongoBin --version 2>&1) -join "`n"
        } finally {
            $ErrorActionPreference = $prevEap
        }
        if ($LASTEXITCODE -ne 0) { return }
        Write-Host "MONGO_SIDECAR_VERSION: $mongoVerOut"
        $global:LASTEXITCODE = 0
    }

    # 5. T5 Release Benchmarks & Speed Regression Floors
    if (-not $SkipBenches) {
        Invoke-Gate "T5 Release Benchmarks (phase0_gates + connector_stage2_bench)" {
            $tol = [double]$Thresholds.regression_tolerance_factor
            $p0Out = cargo bench -j 2 -p deltaring-ring --bench phase0_gates
            if ($LASTEXITCODE -ne 0) { return }
            $p0Text = $p0Out -join "`n"
            Write-Host $p0Text
            $expectedEnvelope = "FrameEnvelope=$($Thresholds.phase0_gates.frame_envelope_bytes)B"
            if ($p0Text -notmatch [regex]::Escape($expectedEnvelope) -or $p0Text -notmatch '100% MATCH') {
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
            if ($LASTEXITCODE -ne 0) { return }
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

    Write-Host "`n[RELEASE GATES PASSED] All static, clippy, release-max, T5 bench, T4 endurance & E2E gates green!" -ForegroundColor Green
} finally {
    Pop-Location
}
