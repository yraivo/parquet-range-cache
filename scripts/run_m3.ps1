param(
    [string]$BuildDir = "build/win-x64-release",
    [string]$OutDir = "results/m3",
    [int]$SetupTimeoutSec = 300,
    [int]$BuildTimeoutSec = 300,
    [int]$TestTimeoutSec = 180,
    [int]$MemProbeTimeoutSec = 180,
    [int]$BenchTimeoutSec = 600,
    [int]$HeartbeatSec = 30
)

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot
$OrigPath = $env:PATH
$OrigUnbuffered = $env:PYTHONUNBUFFERED

function Stop-ProcessTree {
    param([int]$ProcessId)
    try {
        & taskkill.exe /T /F /PID $ProcessId *> $null
    } catch {}
}

function Invoke-StepWithTimeout {
    param(
        [string]$StepLabel,
        [string]$ExePath,
        [string[]]$Arguments,
        [string]$WorkingDirectory,
        [int]$TimeoutSec,
        [int]$StatusIntervalSec,
        [string]$CaptureStdoutPath = "",
        [switch]$AppendCaptureStdout
    )

    $escapedArgs = foreach ($arg in $Arguments) {
        if ($arg -match '[\s"]') { '"' + ($arg -replace '"', '\"') + '"' } else { $arg }
    }
    $argString = ($escapedArgs -join " ")

    $tmpBase = Join-Path ([System.IO.Path]::GetTempPath()) ("prc_m3_" + [Guid]::NewGuid().ToString("N"))
    $tmpOut = "$tmpBase.stdout.log"
    $tmpErr = "$tmpBase.stderr.log"

    $proc = $null
    $outReader = $null
    try {
        [System.IO.File]::WriteAllBytes($tmpOut, @())
        [System.IO.File]::WriteAllBytes($tmpErr, @())

        $startParams = @{
            FilePath               = $ExePath
            WorkingDirectory       = $WorkingDirectory
            RedirectStandardOutput = $tmpOut
            RedirectStandardError  = $tmpErr
            NoNewWindow            = $true
            PassThru               = $true
        }
        if ($argString.Length -gt 0) {
            $startParams["ArgumentList"] = $argString
        }
        $proc = Start-Process @startParams
        $null = $proc.Handle

        $utf8 = New-Object System.Text.UTF8Encoding($false)
        $outStream = New-Object System.IO.FileStream(
            $tmpOut,
            [System.IO.FileMode]::Open,
            [System.IO.FileAccess]::Read,
            ([System.IO.FileShare]::ReadWrite -bor [System.IO.FileShare]::Delete))
        $outReader = New-Object System.IO.StreamReader($outStream, $utf8)
        $capturedLines = [System.Collections.Generic.List[string]]::new()

        $sw = [System.Diagnostics.Stopwatch]::StartNew()
        $nextBeatSec = $StatusIntervalSec

        while (-not $proc.HasExited) {
            while ($null -ne ($line = $outReader.ReadLine())) {
                Write-Host $line
                if ($CaptureStdoutPath) {
                    $capturedLines.Add($line)
                }
            }
            if ($sw.Elapsed.TotalSeconds -ge $TimeoutSec) {
                Stop-ProcessTree -ProcessId $proc.Id
                throw "Step '$StepLabel' exceeded timeout of ${TimeoutSec}s (process tree killed)"
            }
            if ($sw.Elapsed.TotalSeconds -ge $nextBeatSec) {
                Write-Host ("[heartbeat] {0} still running ({1:N0}s / {2}s)..." -f $StepLabel, $sw.Elapsed.TotalSeconds, $TimeoutSec)
                $nextBeatSec += $StatusIntervalSec
            }
            Start-Sleep -Milliseconds 200
        }

        $proc.WaitForExit()
        while ($null -ne ($line = $outReader.ReadLine())) {
            Write-Host $line
            if ($CaptureStdoutPath) {
                $capturedLines.Add($line)
            }
        }
        $outReader.Close()
        $outReader = $null

        $errStream = New-Object System.IO.FileStream(
            $tmpErr,
            [System.IO.FileMode]::Open,
            [System.IO.FileAccess]::Read,
            ([System.IO.FileShare]::ReadWrite -bor [System.IO.FileShare]::Delete))
        $errReader = New-Object System.IO.StreamReader($errStream, $utf8)
        $errText = $errReader.ReadToEnd()
        $errReader.Close()

        if (-not [string]::IsNullOrWhiteSpace($errText)) {
            [Console]::Error.WriteLine($errText.TrimEnd())
        }

        $exitCode = $proc.ExitCode
        if ($exitCode -ne 0) {
            throw "Step '$StepLabel' failed with exit code $exitCode"
        }

        if ($CaptureStdoutPath) {
            $parentDir = Split-Path -Parent $CaptureStdoutPath
            if ($parentDir) {
                New-Item -ItemType Directory -Force -Path $parentDir | Out-Null
            }
            if ($AppendCaptureStdout -and (Test-Path $CaptureStdoutPath)) {
                [System.IO.File]::AppendAllLines($CaptureStdoutPath, $capturedLines, $utf8)
            } else {
                [System.IO.File]::WriteAllLines($CaptureStdoutPath, $capturedLines, $utf8)
            }
        }
        Write-Host ("[ok] {0} finished in {1:N1}s (exit_code=0)" -f $StepLabel, $sw.Elapsed.TotalSeconds)
    } finally {
        if ($null -ne $outReader) {
            $outReader.Close()
        }
        if ($null -ne $proc -and -not $proc.HasExited) {
            Stop-ProcessTree -ProcessId $proc.Id
        }
        Remove-Item $tmpOut, $tmpErr -Force -ErrorAction SilentlyContinue
    }
}

function Publish-StagedArtifactsTransactional {
    param(
        [string]$StageDir,
        [string]$TargetDir,
        [string[]]$ExpectedFiles
    )

    foreach ($fname in $ExpectedFiles) {
        $sp = Join-Path $StageDir $fname
        if (-not (Test-Path $sp) -or (Get-Item $sp).Length -le 0) {
            throw "Staged artifact missing or empty: $fname"
        }
    }

    $pubMutex = New-Object System.Threading.Mutex($false, "Local\ParquetRangeCacheM3PublishMutex")
    $pubLocked = $false
    try {
        try { $pubLocked = $pubMutex.WaitOne(120000) } catch [System.Threading.AbandonedMutexException] { $pubLocked = $true }
        if (-not $pubLocked) {
            throw "Timed out waiting for Local\ParquetRangeCacheM3PublishMutex"
        }

        New-Item -ItemType Directory -Force -Path $TargetDir | Out-Null
        $TargetParent = Split-Path -Parent $TargetDir
        $TargetLeaf = Split-Path -Leaf $TargetDir
        $existingBackups = Get-ChildItem -Path $TargetParent -Filter "$TargetLeaf.__backup_*" -Directory -ErrorAction SilentlyContinue
        if ($existingBackups) {
            throw "Refusing to publish while unrecovered backup directory exists: $($existingBackups[0].FullName)"
        }

        $BackupDir = "$TargetDir.__backup_" + [Guid]::NewGuid().ToString("N")
        New-Item -ItemType Directory -Force -Path $BackupDir | Out-Null

        $backedUp = [System.Collections.Generic.List[string]]::new()
        $installed = [System.Collections.Generic.List[string]]::new()

        try {
            foreach ($fname in $ExpectedFiles) {
                $dst = Join-Path $TargetDir $fname
                $bak = Join-Path $BackupDir $fname
                $src = Join-Path $StageDir $fname
                if (Test-Path $dst) {
                    Move-Item -Force -Path $dst -Destination $bak -ErrorAction Stop
                    $backedUp.Add($fname)
                }
                Move-Item -Force -Path $src -Destination $dst -ErrorAction Stop
                $installed.Add($fname)
            }
        } catch {
            $publishErr = $_
            $restoreErrors = [System.Collections.Generic.List[string]]::new()

            for ($idx = $installed.Count - 1; $idx -ge 0; $idx--) {
                $fname = $installed[$idx]
                $dst = Join-Path $TargetDir $fname
                if (Test-Path $dst) {
                    try {
                        Remove-Item -Force -Path $dst -ErrorAction Stop
                    } catch {
                        $restoreErrors.Add("remove-staged($fname): $($_.Exception.Message)")
                    }
                }
            }

            for ($idx = $backedUp.Count - 1; $idx -ge 0; $idx--) {
                $fname = $backedUp[$idx]
                $bak = Join-Path $BackupDir $fname
                $dst = Join-Path $TargetDir $fname
                if (Test-Path $bak) {
                    if (Test-Path $dst) {
                        $restoreErrors.Add("restore-blocked($fname): target still exists, keeping backup at $bak")
                    } else {
                        try {
                            Move-Item -Force -Path $bak -Destination $dst -ErrorAction Stop
                        } catch {
                            $restoreErrors.Add("restore-move($fname): $($_.Exception.Message)")
                        }
                    }
                } else {
                    $restoreErrors.Add("restore-missing($fname): expected backup missing at $bak")
                }
            }

            if ($restoreErrors.Count -eq 0) {
                Remove-Item $BackupDir -Recurse -Force -ErrorAction SilentlyContinue
                throw "Transactional artifact publish failed (previous generation restored intact): $($publishErr.Exception.Message)"
            } else {
                throw "CRITICAL: Publish failed ($($publishErr.Exception.Message)) AND rollback incomplete ($($restoreErrors -join '; '))."
            }
        }

        Remove-Item $BackupDir -Recurse -Force -ErrorAction SilentlyContinue
    } finally {
        if ($pubLocked) {
            try { $pubMutex.ReleaseMutex() } catch {}
        }
        $pubMutex.Dispose()
    }
}

Push-Location $ProjectRoot
$StageDir = $null
try {
    $env:PYTHONUNBUFFERED = "1"
    $env:PYTHONDONTWRITEBYTECODE = "1"

    Write-Host "[run_m3] Stage 1/5: Verifying pinned inputs & wheel unpack..."
    Invoke-StepWithTimeout `
        -StepLabel "setup_m1_inputs" `
        -ExePath "python" `
        -Arguments @("-B", "-u", "scripts/setup_m1_inputs.py") `
        -WorkingDirectory $ProjectRoot `
        -TimeoutSec $SetupTimeoutSec `
        -StatusIntervalSec $HeartbeatSec

    Write-Host "[run_m3] Stage 2/5: Building native C++20 executables..."
    Invoke-StepWithTimeout `
        -StepLabel "build_msvc_release" `
        -ExePath "powershell" `
        -Arguments @("-NoProfile", "-ExecutionPolicy", "Bypass", "-File", "scripts/build.ps1", "-BuildDir", $BuildDir) `
        -WorkingDirectory $ProjectRoot `
        -TimeoutSec $BuildTimeoutSec `
        -StatusIntervalSec $HeartbeatSec

    $ResolvedBuildDir = if ([System.IO.Path]::IsPathRooted($BuildDir)) { $BuildDir } else { Join-Path $ProjectRoot $BuildDir }
    $ResolvedOutDir = if ([System.IO.Path]::IsPathRooted($OutDir)) { $OutDir } else { Join-Path $ProjectRoot $OutDir }

    $WheelRoot = Join-Path $ProjectRoot "third_party/pyarrow-26.0.1-cp311-win_amd64"
    $PyArrowDir = Join-Path $WheelRoot "pyarrow"
    $PyArrowLibsDir = Join-Path $WheelRoot "pyarrow.libs"
    $env:PATH = "$PyArrowDir;$PyArrowLibsDir;$OrigPath"

    $OutParent = Split-Path -Parent $ResolvedOutDir
    New-Item -ItemType Directory -Force -Path $OutParent | Out-Null
    $StageDir = Join-Path $OutParent (".m3_stage_" + [Guid]::NewGuid().ToString("N"))
    New-Item -ItemType Directory -Force -Path $StageDir | Out-Null

    $TestsExe = Join-Path $ResolvedBuildDir "prc_m2_tests.exe"
    $BenchExe = Join-Path $ResolvedBuildDir "prc_m3_bench.exe"
    $StagedLog = Join-Path $StageDir "m3_bench_output.txt"
    $StagedMemCsv = Join-Path $StageDir "m3_memory_overhead.csv"
    $StagedTrialsCsv = Join-Path $StageDir "m3_trials.csv"
    $StagedRecCsv = Join-Path $StageDir "m3_backend_reconcile.csv"

    Write-Host "[run_m3] Stage 3/5: Running unit tests & preparing verified Parquet inputs..."
    Invoke-StepWithTimeout `
        -StepLabel "prc_m2_tests" `
        -ExePath $TestsExe `
        -Arguments @() `
        -WorkingDirectory $ProjectRoot `
        -TimeoutSec $TestTimeoutSec `
        -StatusIntervalSec $HeartbeatSec

    Invoke-StepWithTimeout `
        -StepLabel "prc_m3_prepare_inputs" `
        -ExePath $BenchExe `
        -Arguments @("--mode", "prepare_inputs") `
        -WorkingDirectory $ProjectRoot `
        -TimeoutSec $SetupTimeoutSec `
        -StatusIntervalSec $HeartbeatSec `
        -CaptureStdoutPath $StagedLog

    Write-Host "[run_m3] Stage 4/5: Running isolated subprocess memory overhead probes..."
    $memCases = @(
        "s3fifo_16mib_repeat_1key",
        "s3fifo_16mib_unique_64keys",
        "no_cache_unique_64keys"
    )
    foreach ($mc in $memCases) {
        Invoke-StepWithTimeout `
            -StepLabel "mem_probe_$mc" `
            -ExePath $BenchExe `
            -Arguments @(
                "--mode", "mem_probe",
                "--case", $mc,
                "--append-mem-csv", $StagedMemCsv,
                "--append-trials-csv", $StagedTrialsCsv,
                "--append-reconcile-csv", $StagedRecCsv
            ) `
            -WorkingDirectory $ProjectRoot `
            -TimeoutSec $MemProbeTimeoutSec `
            -StatusIntervalSec $HeartbeatSec `
            -CaptureStdoutPath $StagedLog `
            -AppendCaptureStdout
    }

    Write-Host "[run_m3] Stage 5/5: Running M3 main ablation & zero-latency CPU suite..."
    Invoke-StepWithTimeout `
        -StepLabel "prc_m3_main_suite" `
        -ExePath $BenchExe `
        -Arguments @("--mode", "main_suite", "--out-dir", $StageDir) `
        -WorkingDirectory $ProjectRoot `
        -TimeoutSec $BenchTimeoutSec `
        -StatusIntervalSec $HeartbeatSec `
        -CaptureStdoutPath $StagedLog `
        -AppendCaptureStdout

    $recRows = @(Import-Csv -LiteralPath $StagedRecCsv)
    $trialRows = @(Import-Csv -LiteralPath $StagedTrialsCsv)
    if ($recRows.Count -ne 6) {
        throw "Expected 6 backend reconciliation rows in m3_backend_reconcile.csv, got $($recRows.Count)"
    }
    [int64]$recSumRows = 0
    [int64]$recSumGets = 0
    [int64]$recSumBytes = 0
    foreach ($rr in $recRows) {
        if ([int64]$rr.backend_delta_gets -ne [int64]$rr.trials_all_sum_gets -or
            [int64]$rr.backend_delta_bytes -ne [int64]$rr.trials_all_sum_bytes) {
            throw "Backend reconciliation mismatch in staged row: $($rr.backend_label)"
        }
        $recSumRows += [int64]$rr.total_trial_rows
        $recSumGets += [int64]$rr.trials_all_sum_gets
        $recSumBytes += [int64]$rr.trials_all_sum_bytes
    }
    [int64]$csvSumGets = 0
    [int64]$csvSumBytes = 0
    foreach ($tr in $trialRows) {
        $csvSumGets += [int64]$tr.remote_gets
        $csvSumBytes += [int64]$tr.remote_bytes
    }
    if ($recSumRows -ne $trialRows.Count -or $recSumGets -ne $csvSumGets -or $recSumBytes -ne $csvSumBytes) {
        throw "Staged m3_trials.csv (rows=$($trialRows.Count), gets=$csvSumGets, bytes=$csvSumBytes) diverged from m3_backend_reconcile.csv (rows=$recSumRows, gets=$recSumGets, bytes=$recSumBytes)"
    }

    Publish-StagedArtifactsTransactional `
        -StageDir $StageDir `
        -TargetDir $ResolvedOutDir `
        -ExpectedFiles @(
            "m3_bench_output.txt",
            "m3_memory_overhead.csv",
            "m3_ablation_reuse.csv",
            "m3_ablation_budgets.csv",
            "m3_ablation_coalesce.csv",
            "m3_zero_latency_cpu.csv",
            "m3_trials.csv",
            "m3_backend_reconcile.csv"
        )
    Write-Host "[run_m3] All M3 stages completed and published to $OutDir."
} finally {
    if ($StageDir -and (Test-Path $StageDir)) {
        Remove-Item $StageDir -Recurse -Force -ErrorAction SilentlyContinue
    }
    $env:PATH = $OrigPath
    $env:PYTHONUNBUFFERED = $OrigUnbuffered
    Pop-Location
}
