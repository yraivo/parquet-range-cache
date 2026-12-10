param(
    [ValidateSet("Release")]
    [string]$BuildType = "Release",
    [string]$BuildDir = "build/win-x64-release"
)

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot
Push-Location $ProjectRoot

try {
    $vswhere = "${env:ProgramFiles(x86)}\Microsoft Visual Studio\Installer\vswhere.exe"
    if (-not (Test-Path $vswhere)) {
        throw "vswhere.exe not found"
    }

    $vsInstallPath = (& $vswhere -version "[17.0,18.0)" -latest -products * -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64 -property installationPath).Trim()
    if (-not $vsInstallPath) {
        throw "VS2022 (17.x) C++ x64 BuildTools not found via vswhere"
    }
    $vsVersion = (& $vswhere -version "[17.0,18.0)" -latest -products * -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64 -property installationVersion).Trim()
    $vcvars64 = Join-Path $vsInstallPath "VC\Auxiliary\Build\vcvars64.bat"
    if (-not (Test-Path $vcvars64)) {
        throw "vcvars64.bat not found under VS2022 installation"
    }

    Write-Host "[toolchain] VS2022 BuildTools version=$vsVersion build_type=$BuildType"

    $buildCmd = @(
        "call `"$vcvars64`" >nul",
        "echo [toolchain] WindowsSdkVersion=!WindowsSDKVersion! VCToolsVersion=!VCToolsVersion!",
        "cl.exe 2>&1 | findstr /C:`"Microsoft`"",
        "cmake -S . -B `"$BuildDir`" -G Ninja -DCMAKE_BUILD_TYPE=$BuildType",
        "cmake --build `"$BuildDir`" --parallel"
    ) -join " && "

    cmd.exe /V:ON /c $buildCmd
    if ($LASTEXITCODE -ne 0) {
        throw "CMake/Ninja build failed with exit code $LASTEXITCODE"
    }
    Write-Host "[ok] Build succeeded in $BuildDir"
} finally {
    Pop-Location
}
