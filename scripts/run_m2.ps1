param(
    [string]$BuildDir = "build/win-x64-release",
    [string]$OutDir = "results/m2",
    [int]$SetupTimeoutSec = 300,
    [int]$BuildTimeoutSec = 300,
    [int]$TestTimeoutSec = 180,
    [int]$BenchTimeoutSec = 600,
    [int]$HeartbeatSec = 30,
    [switch]$TestsOnly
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
        [string]$CaptureStdoutPath = ""
    )

    $escapedArgs = foreach ($arg in $Arguments) {
        if ($arg -match '[\s"]') { '"' + ($arg -replace '"', '\"') + '"' } else { $arg }
    }
    $argString = ($escapedArgs -join " ")

    $tmpBase = Join-Path ([System.IO.Path]::GetTempPath()) ("prc_m2_" + [Guid]::NewGuid().ToString("N"))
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
            [System.IO.File]::WriteAllLines($CaptureStdoutPath, $capturedLines, $utf8)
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

    $pubMutex = New-Object System.Threading.Mutex($false, "Local\ParquetRangeCacheM2PublishMutex")
    $pubLocked = $false
    try {
        try { $pubLocked = $pubMutex.WaitOne(120000) } catch [System.Threading.AbandonedMutexException] { $pubLocked = $true }
        if (-not $pubLocked) {
            throw "Timed out waiting for Local\ParquetRangeCacheM2PublishMutex"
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

        foreach ($fname in $backedUp) {
            $dst = Join-Path $TargetDir $fname
            if (-not (Test-Path $dst)) {
                $restoreErrors.Add("restore-verify($fname): target missing after rollback")
            }
        }

        if ($restoreErrors.Count -eq 0) {
            Remove-Item $BackupDir -Recurse -Force -ErrorAction SilentlyContinue
            throw "Transactional artifact publish failed (previous generation restored intact): $($publishErr.Exception.Message)"
        } else {
            throw "CRITICAL: Publish failed ($($publishErr.Exception.Message)) AND rollback incomplete ($($restoreErrors -join '; ')). Surviving previous-generation files preserved in '$BackupDir'."
        }
    }

    try {
        Remove-Item -Path $BackupDir -Recurse -Force -ErrorAction Stop
    } catch {
        throw "POST-COMMIT BACKUP CLEANUP FAILED: All $($ExpectedFiles.Count) new artifacts are published intact in '$TargetDir', but residual backup directory could not be removed at '$BackupDir' ($($_.Exception.Message))."
    }
    } finally {
        if ($pubLocked) { try { $pubMutex.ReleaseMutex() } catch {} }
        $pubMutex.Dispose()
    }
}

Push-Location $ProjectRoot
$StageDir = $null
try {
    $env:PYTHONUNBUFFERED = "1"
    $env:PYTHONDONTWRITEBYTECODE = "1"

    Write-Host "[run_m2] Stage 1/4: Verifying pinned inputs & wheel unpack..."
    Invoke-StepWithTimeout `
        -StepLabel "setup_m1_inputs" `
        -ExePath "python" `
        -Arguments @("-B", "-u", "scripts/setup_m1_inputs.py") `
        -WorkingDirectory $ProjectRoot `
        -TimeoutSec $SetupTimeoutSec `
        -StatusIntervalSec $HeartbeatSec

    Write-Host "[run_m2] Stage 2/4: Building native C++20 executables..."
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
    $StageDir = Join-Path $OutParent (".m2_stage_" + [Guid]::NewGuid().ToString("N"))
    New-Item -ItemType Directory -Force -Path $StageDir | Out-Null

    $TestsExe = Join-Path $ResolvedBuildDir "prc_m2_tests.exe"
    $StagedTestLog = Join-Path $StageDir "m2_test_output.txt"

    Write-Host "[run_m2] Stage 3/4: Running M2 fault-injection & invariant unit tests..."
    Invoke-StepWithTimeout `
        -StepLabel "prc_m2_tests" `
        -ExePath $TestsExe `
        -Arguments @() `
        -WorkingDirectory $ProjectRoot `
        -TimeoutSec $TestTimeoutSec `
        -StatusIntervalSec $HeartbeatSec `
        -CaptureStdoutPath $StagedTestLog

    if ($TestsOnly) {
        Publish-StagedArtifactsTransactional `
            -StageDir $StageDir `
            -TargetDir $ResolvedOutDir `
            -ExpectedFiles @("m2_test_output.txt")
        Write-Host "[run_m2] TestsOnly completed cleanly."
        exit 0
    }

    $BenchExe = Join-Path $ResolvedBuildDir "prc_m2_bench.exe"
    $StagedBenchLog = Join-Path $StageDir "m2_bench_output.txt"
    Write-Host "[run_m2] Stage 4/4: Running M2 cross-query cache comparison benchmark..."
    Invoke-StepWithTimeout `
        -StepLabel "prc_m2_bench" `
        -ExePath $BenchExe `
        -Arguments @("--out-dir", $StageDir) `
        -WorkingDirectory $ProjectRoot `
        -TimeoutSec $BenchTimeoutSec `
        -StatusIntervalSec $HeartbeatSec `
        -CaptureStdoutPath $StagedBenchLog

    Publish-StagedArtifactsTransactional `
        -StageDir $StageDir `
        -TargetDir $ResolvedOutDir `
        -ExpectedFiles @(
            "m2_test_output.txt",
            "m2_bench_output.txt",
            "m2_comparison.csv",
            "m2_trials.csv",
            "m2_diag.csv",
            "m2_backend_reconcile.csv"
        )
    Write-Host "[run_m2] All M2 stages completed and published to $OutDir."
} finally {
    if ($StageDir -and (Test-Path $StageDir)) {
        Remove-Item $StageDir -Recurse -Force -ErrorAction SilentlyContinue
    }
    $env:PATH = $OrigPath
    $env:PYTHONUNBUFFERED = $OrigUnbuffered
    Pop-Location
}
