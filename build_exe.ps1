# build_exe.ps1 — Build SecExecTracker.exe using PyInstaller
#
# Run this from the project root in a regular (non-admin) PowerShell:
#   .\build_exe.ps1
#
# Output: dist\SecExecTracker.exe  (~25-35 MB, fully self-contained)
# Share the .exe with teammates — they need nothing else installed.
# NOTE: .env is NOT bundled (it would embed secrets in the exe). Put a .env next to the .exe.

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$ProjectRoot = $PSScriptRoot
$Venv        = Join-Path $ProjectRoot "venv"
$Python      = Join-Path $Venv "Scripts\python.exe"
$PyInstaller = Join-Path $Venv "Scripts\pyinstaller.exe"

Write-Host ""
Write-Host "=== SEC Exec Tracker — .exe Builder ===" -ForegroundColor Cyan
Write-Host "Project : $ProjectRoot"
Write-Host "Python  : $Python"
Write-Host ""

# ── 1. Ensure pyinstaller + tkcalendar are installed ──────────────────────
Write-Host "Step 1/3  Checking dependencies..." -ForegroundColor Yellow
& $Python -m pip install pyinstaller tkcalendar --quiet
Write-Host "          Done." -ForegroundColor Green

# ── 2. Run PyInstaller ─────────────────────────────────────────────────────
Write-Host "Step 2/3  Building .exe (this takes 1-2 minutes)..." -ForegroundColor Yellow

# Clean previous build artefacts so we always get a fresh output
if (Test-Path (Join-Path $ProjectRoot "build")) {
    Remove-Item -Recurse -Force (Join-Path $ProjectRoot "build")
}
if (Test-Path (Join-Path $ProjectRoot "dist\SecExecTracker.exe")) {
    Remove-Item -Force (Join-Path $ProjectRoot "dist\SecExecTracker.exe")
}

& $PyInstaller `
    --onefile `
    --windowed `
    --name "SecExecTracker" `
    --add-data "src;src" `
    --hidden-import "sqlalchemy.dialects.sqlite" `
    --hidden-import "sqlalchemy.orm" `
    --hidden-import "anthropic" `
    --hidden-import "tkcalendar" `
    --hidden-import "babel.numbers" `
    --collect-submodules "sqlalchemy" `
    --collect-submodules "anthropic" `
    (Join-Path $ProjectRoot "gui_app.py")

if ($LASTEXITCODE -ne 0) {
    Write-Error "PyInstaller failed (exit code $LASTEXITCODE). Check output above."
}

# ── 3. Confirm output ──────────────────────────────────────────────────────
$ExePath = Join-Path $ProjectRoot "dist\SecExecTracker.exe"
if (-not (Test-Path $ExePath)) {
    Write-Error "Build finished but SecExecTracker.exe not found at: $ExePath"
}

$SizeMB = [math]::Round((Get-Item $ExePath).Length / 1MB, 1)
Write-Host ""
Write-Host "Step 3/3  Build complete!" -ForegroundColor Green
Write-Host ""
Write-Host "  Output : $ExePath"
Write-Host "  Size   : $SizeMB MB"
Write-Host ""
Write-Host "Share dist\SecExecTracker.exe with teammates." -ForegroundColor Cyan
Write-Host "They double-click it — no install needed."
Write-Host ""
