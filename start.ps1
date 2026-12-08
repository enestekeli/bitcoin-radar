[CmdletBinding()]
param([switch]$Diagnostics, [switch]$ReplayStress)
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
$Python = Join-Path $PSScriptRoot '.venv\Scripts\python.exe'
if (-not (Test-Path $Python)) { throw 'Run .\setup.ps1 first.' }
if ($Diagnostics) { & $Python diagnostics.py }
elseif ($ReplayStress) { & $Python -m scripts.replay_stress --events 60000 }
else {
    Write-Host 'Bitcoin Radar: http://127.0.0.1:8766 (Ctrl+C to stop)'
    & $Python app.py
}
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
