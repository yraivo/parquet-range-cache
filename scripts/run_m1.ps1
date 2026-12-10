param(
    [string]$BuildDir = "build/win-x64-release",
    [string]$OutDir = "results/m1",
    [int]$SetupTimeoutSec = 300,
    [int]$BuildTimeoutSec = 300,
    [int]$ProbeTimeoutSec = 120,
    [int]$BenchTimeoutSec = 600,
    [int]$HeartbeatSec = 30,
    [switch]$ProbeOnly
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

    $tmpBase = Join-Path ([System.IO.Path]::GetTempPath()) ("prc_step_" + [Guid]::NewGuid().ToString("N"))
    $tmpOut = "$tmpBase.stdout.log"
    $tmpErr = "$tmpBase.stderr.log"

    $proc = $null
    $outReader = $null
    try {
        [System.IO.File]::WriteAllBytes($tmpOut, @())
        [System.IO.File]::WriteAllBytes($tmpErr, @())

        $procArgs = @{
            FilePath               = $ExePath
            WorkingDirectory       = $WorkingDirectory
            RedirectStandardOutput = $tmpOut
            RedirectStandardError  = $tmpErr
            NoNewWindow            = $true
            PassThru               = $true
        }
        if ($argString.Length -gt 0) {
            $procArgs["ArgumentList"] = $argString
        }
        $proc = Start-Process @procArgs
        $null = $proc.Handle

        $fs = New-Object System.IO.FileStream($tmpOut, [System.IO.FileMode]::Open, [System.IO.FileAccess]::Read, ([System.IO.FileShare]::ReadWrite -bor [System.IO.FileShare]::Delete))
        $outReader = New-Object System.IO.StreamReader($fs, [System.Text.Encoding]::UTF8)

        $sw = [System.Diagnostics.Stopwatch]::StartNew()
        $nextBeat = $StatusIntervalSec
        while (-not $proc.WaitForExit(400)) {
            while ($null -ne ($line = $outReader.ReadLine())) {
                Write-Host $line
            }
            $elapsed = $sw.Elapsed.TotalSeconds
            if ($elapsed -ge $TimeoutSec) {
                Stop-ProcessTree -ProcessId $proc.Id
                throw "Step '$StepLabel' timed out after ${TimeoutSec}s (process tree terminated)"
            }
            if ($elapsed -ge $nextBeat) {
                Write-Host ("[heartbeat] {0} still running ({1:N0}s / {2}s)..." -f $StepLabel, $elapsed, $TimeoutSec)
                $nextBeat += $StatusIntervalSec
            }
        }
        $proc.WaitForExit()
        while ($null -ne ($line = $outReader.ReadLine())) {
            Write-Host $line
        }
        $outReader.Close()
        $outReader = $null

        $errFs = New-Object System.IO.FileStream($tmpErr, [System.IO.FileMode]::Open, [System.IO.FileAccess]::Read, ([System.IO.FileShare]::ReadWrite -bor [System.IO.FileShare]::Delete))
        $errReader = New-Object System.IO.StreamReader($errFs, [System.Text.Encoding]::UTF8)
        $errText = $errReader.ReadToEnd()
        $errReader.Close()
        if ($errText.Length -gt 0) {
            [Console]::Error.Write($errText)
        }

        if ($proc.ExitCode -ne 0) {
            throw "Step '$StepLabel' failed with exit code $($proc.ExitCode)"
        }

        if ($CaptureStdoutPath) {
            $capFs = New-Object System.IO.FileStream($tmpOut, [System.IO.FileMode]::Open, [System.IO.FileAccess]::Read, ([System.IO.FileShare]::ReadWrite -bor [System.IO.FileShare]::Delete))
            $dstFs = New-Object System.IO.FileStream($CaptureStdoutPath, [System.IO.FileMode]::Create, [System.IO.FileAccess]::Write, [System.IO.FileShare]::None)
            try {
                $capFs.CopyTo($dstFs)
            } finally {
                $dstFs.Dispose()
                $capFs.Dispose()
            }
        }
    } finally {
        if ($null -ne $outReader) { $outReader.Dispose() }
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
}

Push-Location $ProjectRoot
$StageDir = $null
try {
    $env:PYTHONUNBUFFERED = "1"
    $env:PYTHONDONTWRITEBYTECODE = "1"

    Write-Host "[run_m1] Stage 1/4: Verifying pinned inputs & wheel unpack..."
    Invoke-StepWithTimeout `
        -StepLabel "setup_m1_inputs" `
        -ExePath "python" `
        -Arguments @("-B", "-u", "scripts/setup_m1_inputs.py") `
        -WorkingDirectory $ProjectRoot `
        -TimeoutSec $SetupTimeoutSec `
        -StatusIntervalSec $HeartbeatSec

    Write-Host "[run_m1] Stage 2/4: Building native C++20 executables..."
    Invoke-StepWithTimeout `
        -StepLabel "build_msvc_release" `
        -ExePath "powershell" `
        -Arguments @("-NoProfile", "-ExecutionPolicy", "Bypass", "-File", "scripts/build.ps1", "-BuildDir", $BuildDir) `
        -WorkingDirectory $ProjectRoot `
        -TimeoutSec $BuildTimeoutSec `
        -StatusIntervalSec $HeartbeatSec

    $ResolvedBuildDir = if ([System.IO.Path]::IsPathRooted($BuildDir)) { $BuildDir } else { Join-Path $ProjectRoot $BuildDir }
    $ResolvedOutDir = if ([System.IO.Path]::IsPathRooted($OutDir)) { $OutDir } else { Join-Path $ProjectRoot $OutDir }
    if (Test-Path $ResolvedOutDir -PathType Leaf) {
        throw "Output directory path points to an existing regular file: $OutDir"
    }

    $ProbeExe = Join-Path $ResolvedBuildDir "prc_footer_probe.exe"
    $BenchExe = Join-Path $ResolvedBuildDir "prc_m1_bench.exe"
    if (-not (Test-Path $ProbeExe)) { throw "Missing executable: $ProbeExe" }
    if (-not (Test-Path $BenchExe)) { throw "Missing executable: $BenchExe" }

    $StageParent = Split-Path -Parent $ResolvedOutDir
    if ($StageParent) { New-Item -ItemType Directory -Force -Path $StageParent | Out-Null }
    $StageDir = "$ResolvedOutDir.__stage_" + [Guid]::NewGuid().ToString("N")
    New-Item -ItemType Directory -Force -Path $StageDir | Out-Null

    $paDir = (Resolve-Path "third_party\pyarrow-26.0.1-cp311-win_amd64\pyarrow").Path
    $paLibsDir = (Resolve-Path "third_party\pyarrow-26.0.1-cp311-win_amd64\pyarrow.libs").Path
    $env:PATH = "$paDir;$paLibsDir;$OrigPath"

    Write-Host "[run_m1] Stage 3/4: Running standalone footer & threshold probe..."
    $stagedProbeOut = Join-Path $StageDir "m1_probe_output.txt"
    Invoke-StepWithTimeout `
        -StepLabel "prc_footer_probe" `
        -ExePath $ProbeExe `
        -Arguments @("--file", "data/yellow_tripdata_2024-01.parquet", "--ttfb-ms", "35", "--bw-mib-s", "128", "--dump-columns") `
        -WorkingDirectory $ProjectRoot `
        -TimeoutSec $ProbeTimeoutSec `
        -StatusIntervalSec $HeartbeatSec `
        -CaptureStdoutPath $stagedProbeOut

    $expectedFiles = @("m1_probe_output.txt")
    if (-not $ProbeOnly) {
        Write-Host "[run_m1] Stage 4/4: Running simulator calibration and M1 layered three-baseline matrix..."
        Invoke-StepWithTimeout `
            -StepLabel "prc_m1_bench" `
            -ExePath $BenchExe `
            -Arguments @("--out-dir", $StageDir) `
            -WorkingDirectory $ProjectRoot `
            -TimeoutSec $BenchTimeoutSec `
            -StatusIntervalSec $HeartbeatSec

        $expectedFiles += @(
            "m1_calibration.csv",
            "m1_baselines.csv",
            "m1_trials.csv",
            "m1_io_trace_sample.csv",
            "m1_interface_diag.csv"
        )
    }

    Publish-StagedArtifactsTransactional -StageDir $StageDir -TargetDir $ResolvedOutDir -ExpectedFiles $expectedFiles
    Write-Host "[ok] All M1 artifacts transactionally published under $OutDir"
} finally {
    if ($null -ne $StageDir -and (Test-Path $StageDir)) {
        Remove-Item $StageDir -Recurse -Force -ErrorAction SilentlyContinue
    }
    $env:PATH = $OrigPath
    $env:PYTHONUNBUFFERED = $OrigUnbuffered
    Pop-Location
}
