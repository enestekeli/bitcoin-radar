[CmdletBinding()]
param([switch]$SkipTests)
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
function Invoke-Checked {
    param([string]$Exe, [string[]]$Arguments)
    & $Exe @Arguments
    if ($LASTEXITCODE -ne 0) { throw "Command failed: $Exe ($LASTEXITCODE)" }
}
$Python = Join-Path $PSScriptRoot '.venv\Scripts\python.exe'
if (-not (Test-Path $Python)) {
    if (Get-Command py -ErrorAction SilentlyContinue) {
        Invoke-Checked 'py' @('-3.12', '-m', 'venv', '.venv')
    } elseif (Get-Command python -ErrorAction SilentlyContinue) {
        Invoke-Checked 'python' @('-m', 'venv', '.venv')
    } else { throw 'Install Python 3.12 from python.org, then rerun setup.' }
}
Invoke-Checked $Python @('-c', 'import sys; assert sys.version_info >= (3, 10), "Python 3.10+ required"')
Invoke-Checked $Python @('-m', 'pip', 'install', '-r', 'requirements.txt')
Invoke-Checked $Python @('-m', 'pip', 'check')
if (-not $SkipTests) { Invoke-Checked $Python @('-m', 'unittest', 'discover', '-s', 'tests', '-q') }
Write-Host 'Setup complete. Run .\start.ps1'
