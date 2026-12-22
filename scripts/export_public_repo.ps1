param(
    [Parameter(Mandatory = $true)]
    [string]$DestDir,
    [switch]$InitGitCommits,
    [string[]]$ExtraForbiddenPatterns = @()
)

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot
$DestDir = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($DestDir)

$M1Files = @(
    ".gitignore",
    "CMakeLists.txt",
    "src/simulated_file.hpp",
    "src/simulated_file.cpp",
    "src/probe_main.cpp",
    "src/m1_bench_main.cpp",
    "scripts/setup_m1_inputs.py",
    "scripts/build.ps1",
    "scripts/run_m1.ps1",
    "results/m1/m1_probe_output.txt",
    "results/m1/m1_calibration.csv",
    "results/m1/m1_baselines.csv",
    "results/m1/m1_trials.csv",
    "results/m1/m1_io_trace_sample.csv",
    "results/m1/m1_interface_diag.csv"
)

$M2Files = @(
    "src/versioned_block_cache.hpp",
    "src/versioned_block_cache.cpp",
    "src/m2_cache_test.cpp",
    "src/m2_bench_main.cpp",
    "scripts/run_m2.ps1",
    "results/m2/m2_test_output.txt",
    "results/m2/m2_bench_output.txt",
    "results/m2/m2_comparison.csv",
    "results/m2/m2_trials.csv",
    "results/m2/m2_diag.csv",
    "results/m2/m2_backend_reconcile.csv"
)

$M3Files = @(
    "README.md",
    "RUNLOG.md",
    "STUDY_PACK.md",
    "src/m3_bench_main.cpp",
    "scripts/run_m3.ps1",
    "scripts/export_public_repo.ps1",
    "results/m3/m3_bench_output.txt",
    "results/m3/m3_memory_overhead.csv",
    "results/m3/m3_ablation_reuse.csv",
    "results/m3/m3_ablation_budgets.csv",
    "results/m3/m3_ablation_coalesce.csv",
    "results/m3/m3_zero_latency_cpu.csv",
    "results/m3/m3_trials.csv",
    "results/m3/m3_backend_reconcile.csv"
)

$M4Files = @(
    "CMakeLists.txt",
    "README.md",
    "RUNLOG.md",
    "STUDY_PACK.md",
    "include/parquet_range_cache/block_cache.hpp",
    "include/parquet_range_cache/caching_file_system.hpp",
    "include/parquet_range_cache/gcs_versioned_handle.hpp",
    "src/arrow_file_origin.hpp",
    "src/block_cache_internal.hpp",
    "src/cache_test_cases.hpp",
    "src/cache_test_support.cpp",
    "src/caching_file_system.cpp",
    "src/gcs_versioned_handle.cpp",
    "src/m2_bench_main.cpp",
    "src/m2_cache_test.cpp",
    "src/m2_cache_test_main.cpp",
    "src/m3_bench_main.cpp",
    "src/m4_cache_test.cpp",
    "src/m4_gcs_race_verify.cpp",
    "src/versioned_block_cache.cpp",
    "src/versioned_block_cache.hpp",
    "scripts/export_public_repo.ps1",
    "scripts/run_m4_gcs.py",
    "scripts/run_m4_linux.sh",
    "results/m4/m4_linux_asan_ubsan.txt",
    "results/m4/m4_linux_tsan.txt",
    "results/m4/m4_gcs_generation_race.txt",
    "results/m4/m4_windows_regression.txt"
)
$AllFiles = @($M1Files + $M2Files + $M3Files + $M4Files | Select-Object -Unique)

# Generic hygiene patterns catching local paths, private/CGNAT subnets, unredacted gs:// URIs,
# SSH key paths, OAuth bearer tokens, hex-escaped obfuscations, and parent-repo relative links.
# Environment-specific literal allow/block lists should be passed via -ExtraForbiddenPatterns.
$ForbiddenPatterns = @(
    '[A-Za-z]:[\\/]+Users[\\/]',
    '[A-Za-z]:[\\/]+Project\b',
    '(?<![A-Za-z0-9_])/home/[a-z_][a-z0-9_-]*\b',
    '\b100\.(6[4-9]|[7-9]\d|1[01]\d|12[0-7])\.\d{1,3}\.\d{1,3}\b',
    '\b10\.\d{1,3}\.\d{1,3}\.\d{1,3}\b',
    '\b192\.168\.\d{1,3}\.\d{1,3}\b',
    '\b172\.(1[6-9]|2\d|3[01])\.\d{1,3}\.\d{1,3}\b',
    '\bgs://(?!<)[a-z0-9][a-z0-9._-]{2,62}\b',
    '[\\/]\.ssh[\\/]',
    'ya29\.[A-Za-z0-9._-]+',
    '\\x[0-9a-f]{2}',
    '\.\.[\\/]\.\.[\\/]reviews\b',
    '\.\.[\\/](ROADMAP|PLAYBOOK)\.md\b'
) + @($ExtraForbiddenPatterns | Where-Object { $_ })

function Assert-PublicFile([string]$File, [string]$Name) {
    if (-not (Test-Path -LiteralPath $File -PathType Leaf)) {
        throw "Missing whitelisted export file '$Name'."
    }
    $content = [System.IO.File]::ReadAllText($File, [System.Text.Encoding]::UTF8)
    foreach ($pattern in $ForbiddenPatterns) {
        if ($content -match $pattern) {
            throw "Forbidden pattern detected in '$Name'."
        }
    }
}

foreach ($rel in $AllFiles) {
    Assert-PublicFile (Join-Path $ProjectRoot $rel) $rel
}

if (Test-Path -LiteralPath $DestDir) {
    $existing = @(Get-ChildItem -LiteralPath $DestDir -Force -ErrorAction SilentlyContinue)
    if ($existing.Count -gt 0) {
        throw "Destination directory '$DestDir' already exists and is not empty."
    }
} else {
    New-Item -ItemType Directory -Force -Path $DestDir | Out-Null
}

function Copy-FileSubset([string[]]$RelPaths, [string]$SourceRoot = $ProjectRoot) {
    foreach ($rel in $RelPaths) {
        $src = Join-Path $SourceRoot $rel
        $dst = Join-Path $DestDir $rel
        $parent = Split-Path -Parent $dst
        if ($parent) {
            New-Item -ItemType Directory -Force -Path $parent | Out-Null
        }
        Copy-Item -LiteralPath $src -Destination $dst -Force
    }
}

if (-not $InitGitCommits) {
    Copy-FileSubset $AllFiles
    Write-Host "[export] Exported $($AllFiles.Count) clean whitelisted files."
    return
}

function Commit-Stage([string]$Message) {
    & git add --all
    if ($LASTEXITCODE -ne 0) { throw "git add failed" }
    & git -c user.name="Public Export" -c user.email="public-export@users.noreply.github.com" commit -m $Message | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "git commit failed" }
}

# Find the M3 snapshot in the source repository or in a staged public export.
$sourceGitRoot = (& git -C $ProjectRoot rev-parse --show-toplevel | Out-String).Trim()
if (-not $sourceGitRoot) {
    throw "Staged export requires Git history with the M3 snapshot."
}
$sourceGitPrefix = (& git -C $ProjectRoot rev-parse --show-prefix | Out-String).Trim()
$baseline = $null
foreach ($revision in (& git -C $ProjectRoot log --format=%H -- CMakeLists.txt)) {
    $objectName = '{0}:{1}CMakeLists.txt' -f $revision, $sourceGitPrefix
    $historicalCmake = (& git -C $sourceGitRoot show $objectName | Out-String)
    if ($historicalCmake -match 'add_executable\(prc_m3_bench' -and $historicalCmake -notmatch 'prc_m4_gtest') {
        $baseline = $revision
        break
    }
}
if (-not $baseline) {
    throw "M3 snapshot is missing from Git history."
}

Push-Location -LiteralPath $DestDir
$snapshot = $null
$archive = $null
try {
    & git init -b main | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "git init failed" }
    & git config core.autocrlf false

    $exportRoot = (Get-Location).ProviderPath
    $snapshot = Join-Path $exportRoot ".git/export-history"
    $archive = Join-Path $exportRoot ".git/export-history.zip"
    $historicalFiles = @($M1Files + $M2Files + $M3Files)
    $paths = @($historicalFiles | ForEach-Object { "$sourceGitPrefix$_" })
    & git -C $sourceGitRoot archive --format=zip "--output=$archive" $baseline -- @paths
    if ($LASTEXITCODE -ne 0) { throw "git archive failed" }
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    [System.IO.Compression.ZipFile]::ExtractToDirectory($archive, $snapshot)
    $historicalRoot = if ($sourceGitPrefix) { Join-Path $snapshot $sourceGitPrefix } else { $snapshot }
    $oldExporter = Join-Path $historicalRoot "scripts/export_public_repo.ps1"
    $oldScript = [System.IO.File]::ReadAllText($oldExporter, [System.Text.Encoding]::UTF8)
    $oldScript = $oldScript -replace '(&\s*git\s+config\s+user\.name\s+)"[^"]*"', '$1"Public Export"'
    $oldScript = $oldScript -replace '(&\s*git\s+config\s+user\.email\s+)"[^"]*"', '$1"public-export@users.noreply.github.com"'
    [System.IO.File]::WriteAllText($oldExporter, $oldScript, (New-Object System.Text.UTF8Encoding($false)))
    foreach ($rel in $historicalFiles) {
        Assert-PublicFile (Join-Path $historicalRoot $rel) $rel
    }

    $cmakeDest = Join-Path $exportRoot "CMakeLists.txt"
    $cmakeM3 = [System.IO.File]::ReadAllText((Join-Path $historicalRoot "CMakeLists.txt"))
    $cmakeM2 = $cmakeM3 -replace '(?ms)\r?\nadd_executable\(prc_m3_bench.*$', ""
    $cmakeM1 = $cmakeM2 -replace '\r?\n\s*src/versioned_block_cache\.cpp', '' -replace '(?ms)\r?\nadd_executable\(prc_m2_tests.*$', ""

    Copy-FileSubset ($M1Files | Where-Object { $_ -ne "CMakeLists.txt" }) $historicalRoot
    [System.IO.File]::WriteAllText($cmakeDest, $cmakeM1.TrimEnd() + [Environment]::NewLine)
    Commit-Stage "feat(m1): add Arrow probe, simulator, and native baselines"

    Copy-FileSubset $M2Files $historicalRoot
    [System.IO.File]::WriteAllText($cmakeDest, $cmakeM2.TrimEnd() + [Environment]::NewLine)
    Commit-Stage "feat(m2): add versioned block cache and fault-injection tests"

    Copy-FileSubset $M3Files $historicalRoot
    Copy-FileSubset @("CMakeLists.txt") $historicalRoot
    Commit-Stage "feat(m3): add ablations and process memory measurements"

    Copy-FileSubset $AllFiles
    Commit-Stage "feat(m4): expose cache component and verify Linux and GCS"
    Write-Host "[export] Initialized four stages with $($AllFiles.Count) whitelisted files."
} finally {
    if ($snapshot -and (Test-Path -LiteralPath $snapshot)) {
        $resolved = (Resolve-Path -LiteralPath $snapshot).ProviderPath
        $expected = [System.IO.Path]::GetFullPath((Join-Path $exportRoot ".git/export-history"))
        if ($resolved -eq $expected) {
            Remove-Item -LiteralPath $resolved -Recurse -Force
        }
    }
    if ($archive -and (Test-Path -LiteralPath $archive)) {
        Remove-Item -LiteralPath $archive -Force
    }
    Pop-Location
}
