<#
.SYNOPSIS
    Workspace disk-space maintenance script for DeltaRing (Windows NTFS + Cargo + Docker).
.DESCRIPTION
    -Mode light (default):
        Preserves active compiled dependency caches (.rlib/.rmeta) while reclaiming bloat:
        1) Prunes duplicate/older hash-suffixed .pdb/.exe files in target/debug/deps (keeps newest per stem)
        2) Clears target/debug/incremental (fast to regenerate, often 5-10 GB)
        3) Cleans scratch/, stale %TEMP%\deltaring_* dirs, and leftover deltaring.ephemeral=true Docker containers
        4) Ensures NTFS transparent compression (`compact /c`) is enabled on target/
    -Mode deep:
        Full `cargo clean` + recreates target/ with NTFS transparent compression enabled +
        cleans ephemeral Docker containers, dangling volumes, and Docker build cache.
        Pass -PruneDockerImages to also remove unused Docker images (e.g., postgres/seaweedfs/kafka).
#>
param(
    [ValidateSet("light", "deep")]
    [string]$Mode = "light",
    [switch]$SkipNtfsCompact,
    [switch]$PruneDockerImages
)

$ErrorActionPreference = "Stop"
$RepoRoot = Resolve-Path (Join-Path $PSScriptRoot "..")
$TargetDir = Join-Path $RepoRoot "target"
$DriveLetter = ($RepoRoot.Path.Substring(0, 1))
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

function Get-DriveFreeGB([string]$Letter) {
    $d = Get-PSDrive -Name $Letter -ErrorAction SilentlyContinue
    if ($d) { return [math]::Round($d.Free / 1GB, 2) }
    return 0
}

function Get-DirLogicalGB([string]$Path) {
    if (-not (Test-Path $Path)) { return 0 }
    $sum = (Get-ChildItem $Path -Recurse -File -ErrorAction SilentlyContinue | Measure-Object Length -Sum).Sum
    if (-not $sum) { return 0 }
    return [math]::Round($sum / 1GB, 2)
}

function Enable-NtfsCompression([string]$Path) {
    if ($SkipNtfsCompact) { return }
    if (-not (Test-Path $Path)) {
        New-Item -ItemType Directory -Path $Path -Force | Out-Null
    }
    Write-Host "[ntfs] Enabling transparent NTFS compression on $Path ..." -ForegroundColor Cyan
    & compact.exe /c /s /i /q $Path | Out-Null
}

function Cleanup-TempAndScratch {
    $scratchDir = Join-Path $RepoRoot "scratch"
    if (Test-Path $scratchDir) {
        Get-ChildItem $scratchDir -Force -ErrorAction SilentlyContinue | Where-Object { $_.Name -ne ".gitkeep" } | Remove-Item -Recurse -Force -ErrorAction SilentlyContinue
    }
    if ($env:TEMP -and (Test-Path $env:TEMP)) {
        Get-ChildItem $env:TEMP -Directory -Filter "deltaring_*" -ErrorAction SilentlyContinue | Remove-Item -Recurse -Force -ErrorAction SilentlyContinue
    }
}

function Cleanup-Docker([bool]$Deep) {
    if (-not (Get-Command docker -ErrorAction SilentlyContinue)) { return }
    docker info 2>$null | Out-Null
    if ($LASTEXITCODE -ne 0) {
        Write-Host "[docker] Daemon is not running; skipping Docker cleanup." -ForegroundColor DarkGray
        return
    }
    $ids = docker ps -aq --filter "label=deltaring.ephemeral=true" 2>$null
    if ($ids) {
        foreach ($id in $ids) {
            if ($id.Trim()) { docker rm -f -v $id.Trim() | Out-Null }
        }
    }
    if ($Deep) {
        docker builder prune -f 2>$null | Out-Null
        docker volume prune -f 2>$null | Out-Null
        if ($PruneDockerImages) {
            Write-Host "[docker] Pruning unused images..." -ForegroundColor Yellow
            docker image prune -a -f 2>$null | Out-Null
        }
    }
}

$freeBefore = Get-DriveFreeGB $DriveLetter
$targetBefore = Get-DirLogicalGB $TargetDir
Write-Host "=== DeltaRing Space Cleaner (Mode=$Mode) ===" -ForegroundColor Cyan
Write-Host ("Before: {0}:\ free = {1} GB | target/ logical = {2} GB" -f $DriveLetter, $freeBefore, $targetBefore)

Push-Location $RepoRoot
try {
    if ($Mode -eq "deep") {
        Write-Host "[cargo] Running full cargo clean..." -ForegroundColor Yellow
        cargo clean
        if ($LASTEXITCODE -ne 0) { throw "cargo clean failed ($LASTEXITCODE)" }
        Enable-NtfsCompression $TargetDir
        Cleanup-TempAndScratch
        Cleanup-Docker $true
    } else {
        # Light mode: preserve active .rlib/.rmeta caches; strip incremental + duplicate stale .pdb/.exe
        $incDir = Join-Path $TargetDir "debug\incremental"
        if (Test-Path $incDir) {
            $incGB = Get-DirLogicalGB $incDir
            Remove-Item -Recurse -Force $incDir -ErrorAction SilentlyContinue
            Write-Host ("[cargo] Removed debug\incremental ({0} GB)" -f $incGB) -ForegroundColor Green
        }
        $depsDir = Join-Path $TargetDir "debug\deps"
        if (Test-Path $depsDir) {
            $removedBytes = 0L
            $removedCount = 0
            # Group hash-suffixed binaries/symbols (e.g., deltaring_plan-<16hex>.pdb) by stem+ext, keep only newest
            $files = Get-ChildItem $depsDir -File -ErrorAction SilentlyContinue | Where-Object {
                ($_.Extension -in @(".pdb", ".exe")) -and ($_.BaseName -match "^(.+)-[0-9a-f]{16}$")
            }
            $groups = $files | Group-Object { ($_.BaseName -replace "-[0-9a-f]{16}$", "") + $_.Extension }
            foreach ($g in $groups) {
                $stale = $g.Group | Sort-Object LastWriteTime -Descending | Select-Object -Skip 1
                foreach ($f in $stale) {
                    $removedBytes += $f.Length
                    Remove-Item -Force $f.FullName -ErrorAction SilentlyContinue
                    $removedCount++
                }
            }
            Write-Host ("[cargo] Pruned {0} duplicate stale .pdb/.exe files ({1} GB)" -f $removedCount, [math]::Round($removedBytes / 1GB, 2)) -ForegroundColor Green
        }
        if (Test-Path $TargetDir) {
            Enable-NtfsCompression $TargetDir
        }
        Cleanup-TempAndScratch
        Cleanup-Docker $false
    }
} finally {
    Pop-Location
}

$freeAfter = Get-DriveFreeGB $DriveLetter
$targetAfter = Get-DirLogicalGB $TargetDir
$reclaimed = [math]::Round($freeAfter - $freeBefore, 2)
Write-Host ("After : {0}:\ free = {1} GB (reclaimed +{2} GB) | target/ logical = {3} GB" -f $DriveLetter, $freeAfter, $reclaimed, $targetAfter) -ForegroundColor Green
