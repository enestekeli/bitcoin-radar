[CmdletBinding()]
param([switch]$Diagnostics, [switch]$ReplayStress, [switch]$ResearchStress, [switch]$ResearchReview, [switch]$ResearchObserve, [switch]$RecordMicro, [switch]$MicroShadow, [switch]$MicroStress, [int]$MicroEvents=100000, [int]$MicroRate=2000, [int]$SoakMinutes=0, [switch]$SoakMarket, [switch]$ResearchSoak)
$ErrorActionPreference = 'Stop'
if ($MicroShadow -and (-not $ResearchObserve -or -not $RecordMicro)) { throw '-MicroShadow requires -ResearchObserve -RecordMicro.' }
if ($RecordMicro -and -not $ResearchObserve) { throw '-RecordMicro requires -ResearchObserve.' }
Set-Location $PSScriptRoot
$Python = Join-Path $PSScriptRoot '.venv\Scripts\python.exe'
if (-not (Test-Path $Python)) { throw 'Run .\setup.ps1 first.' }
if ($Diagnostics) { & $Python diagnostics.py }
elseif ($ReplayStress) { & $Python -m scripts.replay_stress --events 60000 }
elseif ($MicroStress) { & $Python -m scripts.micro_stress --events $MicroEvents --rate $MicroRate }
elseif ($ResearchStress) { & $Python -m scripts.prospective_stress }
elseif ($ResearchSoak) {
    $Minutes = if ($SoakMinutes -gt 0) { $SoakMinutes } else { 1440 }
    & $Python -m scripts.research_soak --minutes $Minutes
}
elseif ($ResearchReview) { & $Python prospective_review.py opportunities.sqlite3 }
elseif ($ResearchObserve) {
    $Previous = $env:BITCOIN_RADAR_RESEARCH_SHADOW
    $PreviousRecord = $env:BITCOIN_RADAR_RECORD_MICRO
    $PreviousMicroShadow = $env:BITCOIN_RADAR_MICRO_SHADOW
    try {
        $env:BITCOIN_RADAR_RESEARCH_SHADOW = '1'
        $env:BITCOIN_RADAR_RECORD_MICRO = if ($RecordMicro) { '1' } else { '0' }
        $env:BITCOIN_RADAR_MICRO_SHADOW = if ($MicroShadow) { '1' } else { '0' }
        Write-Host 'Research shadow only: automatic and manual virtual fills disabled.'
        & $Python app.py
        $ResearchExit = $LASTEXITCODE
    } finally {
        $env:BITCOIN_RADAR_RESEARCH_SHADOW = $Previous
        $env:BITCOIN_RADAR_RECORD_MICRO = $PreviousRecord
        $env:BITCOIN_RADAR_MICRO_SHADOW = $PreviousMicroShadow
    }
    if ($ResearchExit -ne 0) { exit $ResearchExit }
}
elseif ($SoakMinutes -gt 0) {
    $MarketEvery = if ($SoakMarket) { 120 } else { 0 }
    & $Python -m scripts.soak --minutes $SoakMinutes --market-every $MarketEvery
}
else {
    Write-Host 'Bitcoin Radar: http://127.0.0.1:8766 (Ctrl+C to stop)'
    & $Python app.py
}
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
