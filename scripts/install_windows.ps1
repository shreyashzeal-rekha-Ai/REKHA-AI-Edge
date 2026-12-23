<#
.SYNOPSIS
    Installs rekha-edge on Windows using Docker Desktop or NSSM Python service.
.PARAMETER Mode
    "docker" (default) or "nssm"
#>
param(
    [ValidateSet("docker", "nssm")]
    [string]$Mode = "docker",
    [string]$InstallDir = "C:\ProgramData\rekha-edge"
)

$ErrorActionPreference = "Stop"
$RepoRoot = Resolve-Path (Join-Path $PSScriptRoot "..")

New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null
New-Item -ItemType Directory -Force -Path (Join-Path $InstallDir "data") | Out-Null
New-Item -ItemType Directory -Force -Path (Join-Path $InstallDir "config") | Out-Null

$EnvFile = Join-Path $RepoRoot ".env"
if (-not (Test-Path $EnvFile)) {
    Copy-Item (Join-Path $RepoRoot ".env.example") $EnvFile
    Write-Host "Created $EnvFile — edit it with your server URL, PAIRING_CODE, and SRT_PASSPHRASE."
}

$CamFile = Join-Path $RepoRoot "config\local_cameras.yaml"
if (-not (Test-Path $CamFile)) {
    Copy-Item (Join-Path $RepoRoot "config\local_cameras.example.yaml") $CamFile
    Write-Host "Created $CamFile — edit it with your local camera URLs."
}

if ($Mode -eq "docker") {
    Write-Host "Building and starting rekha-edge via Docker Compose..."
    Push-Location $RepoRoot
    try {
        docker compose up -d --build
    } finally {
        Pop-Location
    }
    Write-Host "Done! View logs with: docker compose logs -f"
    exit 0
}

# NSSM native Windows service mode
$Nssm = Get-Command nssm -ErrorAction SilentlyContinue
if (-not $Nssm) {
    throw "NSSM not found in PATH. Install via 'winget install NSSM.NSSM' or use -Mode docker."
}
$Python = Get-Command python -ErrorAction SilentlyContinue
if (-not $Python) {
    throw "Python 3.11+ not found in PATH."
}
$Ffmpeg = Get-Command ffmpeg -ErrorAction SilentlyContinue
if (-not $Ffmpeg) {
    Write-Warning "ffmpeg not found in PATH. Install via 'winget install Gyan.FFmpeg'."
}

$VenvPath = Join-Path $InstallDir "venv"
if (-not (Test-Path $VenvPath)) {
    & python -m venv $VenvPath
}
& (Join-Path $VenvPath "Scripts\pip.exe") install -r (Join-Path $RepoRoot "requirements.txt")

$ServiceName = "rekha-edge"
$VenvPython = Join-Path $VenvPath "Scripts\python.exe"
$StateFile = Join-Path $InstallDir "data\state.json"

& nssm install $ServiceName $VenvPython "-m edge.main --env-file `"$EnvFile`""
& nssm set $ServiceName AppDirectory $RepoRoot
& nssm set $ServiceName AppEnvironmentExtra "STATE_FILE=$StateFile" "LOCAL_CAMERAS_FILE=$CamFile"
& nssm set $ServiceName AppRestartDelay 5000
& nssm set $ServiceName AppStdout (Join-Path $InstallDir "rekha-edge.out.log")
& nssm set $ServiceName AppStderr (Join-Path $InstallDir "rekha-edge.err.log")
& nssm start $ServiceName
Write-Host "Installed and started Windows service '$ServiceName'."
