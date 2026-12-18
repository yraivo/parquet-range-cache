param(
    [Parameter(Mandatory = $true)]
    [string]$DestDir,
    [switch]$InitGitCommits
)

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot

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

$AllFiles = @($M1Files + $M2Files + $M3Files)

# Generic patterns catching Windows drive paths, Tailscale CGNAT IPs, and parent-repo links
# without embedding any literal private hostnames or usernames in this public script.
$ForbiddenPatterns = @(
    '[A-Za-z]:[\\/]+Users[\\/]',
    '[A-Za-z]:[\\/]+Project\b',
    '\b100\.(6[4-9]|[7-9]\d|1[01]\d|12[0-7])\.\d{1,3}\.\d{1,3}\b',
    '\.\.[\\/]\.\.[\\/]reviews\b',
    '\.\.[\\/](ROADMAP|PLAYBOOK)\.md\b'
)

foreach ($rel in $AllFiles) {
    $srcPath = Join-Path $ProjectRoot $rel
    if (-not (Test-Path -LiteralPath $srcPath -PathType Leaf)) {
        throw "Missing whitelisted export file: $rel"
    }
    if ($rel -ne "scripts/export_public_repo.ps1") {
        $text = [System.IO.File]::ReadAllText($srcPath, [System.Text.Encoding]::UTF8)
        foreach ($pat in $ForbiddenPatterns) {
            if ($text -match $pat) {
                throw "Forbidden local/internal pattern '$pat' detected in '$rel'"
            }
        }
    }
}

if (Test-Path -LiteralPath $DestDir) {
    $existing = @(Get-ChildItem -LiteralPath $DestDir -Force -ErrorAction SilentlyContinue)
    if ($existing.Count -gt 0) {
        throw "Destination directory '$DestDir' already exists and is not empty."
    }
} else {
    New-Item -ItemType Directory -Force -Path $DestDir | Out-Null
}

function Copy-FileSubset([string[]]$RelPaths) {
    foreach ($rel in $RelPaths) {
        $src = Join-Path $ProjectRoot $rel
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
    Write-Host "[export] Exported $($AllFiles.Count) clean whitelisted files to '$DestDir'."
    exit 0
}

Push-Location $DestDir
try {
    & git init -b main | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "git init failed" }
    & git config core.autocrlf false
    & git config user.name "Public Export"
    & git config user.email "public-export@users.noreply.github.com"

    # Commit 1: M1 standalone probe, simulator calibration, and native Arrow baselines
    Copy-FileSubset ($M1Files | Where-Object { $_ -ne "CMakeLists.txt" })
    $cmakeFull = [System.IO.File]::ReadAllText((Join-Path $ProjectRoot "CMakeLists.txt"), [System.Text.Encoding]::UTF8)
    $cmakeM1 = $cmakeFull -replace '(?ms)\r?\n\s*src/versioned_block_cache\.cpp', '' `
                          -replace '(?ms)\r?\nadd_executable\(prc_m2_tests.*$', "`n"
    [System.IO.File]::WriteAllText((Join-Path $DestDir "CMakeLists.txt"), $cmakeM1, (New-Object System.Text.UTF8Encoding($false)))
    & git add --all
    & git commit -m "feat(m1): add Arrow C++20 probe, network simulator, and native prebuffer baselines" | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "git commit M1 failed" }

    # Commit 2: M2 versioned block cache, fault-injection tests, and LRU vs S3-FIFO benchmark
    Copy-FileSubset $M2Files
    $cmakeM2 = $cmakeFull -replace '(?ms)\r?\nadd_executable\(prc_m3_bench.*$', "`n"
    [System.IO.File]::WriteAllText((Join-Path $DestDir "CMakeLists.txt"), $cmakeM2, (New-Object System.Text.UTF8Encoding($false)))
    & git add --all
    & git commit -m "feat(m2): implement cross-query versioned block cache with S3-FIFO and fault-injection tests" | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "git commit M2 failed" }

    # Commit 3: M3 ablations, subprocess memory probe, README/RUNLOG/STUDY_PACK
    Copy-FileSubset ($M3Files + @("CMakeLists.txt"))
    & git add --all
    & git commit -m "feat(m3): add 3-way ablations, subprocess memory probe, zero-latency check, and docs" | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "git commit M3 failed" }

    Write-Host "[export] Initialized clean 3-commit standalone repo ($($AllFiles.Count) files) at '$DestDir'."
} finally {
    Pop-Location
}
