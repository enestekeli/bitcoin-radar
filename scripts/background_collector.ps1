# Install/control one silent collector per data root. No API keys or orders.
[CmdletBinding()]
param(
    [ValidateSet('Install','Status','Pause','Resume','Uninstall')][string]$Action='Status',
    [string]$DataRoot='',
    [ValidateRange(60,1800)][int]$SegmentSeconds=600,
    [ValidateRange(16,4096)][int]$BudgetGiB=64,
    [switch]$AtBoot
)
$ErrorActionPreference='Stop'
$repo=Split-Path -Parent $PSScriptRoot
if (-not $DataRoot) { $DataRoot=Join-Path $repo 'diagnostics\background-capture' }
$root=[IO.Path]::GetFullPath($DataRoot)
$hash=[Security.Cryptography.SHA256]::Create()
try { $key=([BitConverter]::ToString($hash.ComputeHash([Text.Encoding]::UTF8.GetBytes($root.ToUpperInvariant())))).Replace('-','').Substring(0,12) }
finally { $hash.Dispose() }
$name="BitcoinRadar-Collector-$key"
$config=Join-Path $root 'config.json'
$pause=Join-Path $root 'pause'
$status=Join-Path $root 'status.json'
$task=Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
if ($Action -eq 'Status') {
    if ($task) { $task | Select-Object TaskName,State; Get-ScheduledTaskInfo -TaskName $name | Select-Object LastRunTime,LastTaskResult,NextRunTime }
    else { Write-Output 'Task not installed.' }
    Write-Output "Data root: $root"
    if (Test-Path -LiteralPath $status) { Get-Content -LiteralPath $status -Raw }
    if (Test-Path -LiteralPath $pause) { Write-Output 'Pause requested; current segment may still finish.' }
    return
}
if ($Action -eq 'Pause') {
    if (-not $task) { throw 'Task not installed.' }
    [void](New-Item -Path $pause -ItemType File -Force)
    Disable-ScheduledTask -TaskName $name | Out-Null
    Write-Output 'Pause requested. Current segment finishes normally; future starts disabled.'
    return
}
if ($Action -eq 'Resume') {
    if (-not $task) { throw 'Task not installed.' }
    if (Test-Path -LiteralPath $pause) { Remove-Item -LiteralPath $pause }
    Enable-ScheduledTask -TaskName $name | Out-Null
    Start-ScheduledTask -TaskName $name
    Write-Output 'Collector enabled. Check Status for actual state.'
    return
}
if ($Action -eq 'Uninstall') {
    if (-not $task) { Write-Output 'Task not installed.'; return }
    if ($task.State -eq 'Running') { throw 'Pause first and let the current segment finish; no forced stop.' }
    # A paused task can show Disabled even with a live child. Check lease too.
    $lease=Join-Path $root 'worker.lock'
    if (Test-Path -LiteralPath $lease) {
        $f=[IO.File]::Open($lease,[IO.FileMode]::Open,[IO.FileAccess]::ReadWrite,[IO.FileShare]::None)
        $f.Dispose()
    }
    Unregister-ScheduledTask -TaskName $name -Confirm:$false
    Write-Output "Task removed. All data preserved: $root"
    return
}
if ($task) { throw 'Already installed. Use Status, Pause or Resume; uninstall before re-registering.' }
$exe=Join-Path $repo 'rust-market-live\target\release\radar-market-live.exe'
$worker=Join-Path $PSScriptRoot 'background_collector.py'
if (-not (Test-Path -LiteralPath $exe -PathType Leaf)) { throw 'Build Rust release first.' }
$python=(& py -3.12 -c 'import sys; print(sys.executable)' | Select-Object -Last 1)
if ($LASTEXITCODE -ne 0 -or -not $python) { throw 'Python 3.12 required.' }
$pythonw=Join-Path (Split-Path -Parent $python) 'pythonw.exe'
if (-not (Test-Path -LiteralPath $pythonw -PathType Leaf)) { throw 'pythonw.exe not found; no console fallback.' }
[void][IO.Directory]::CreateDirectory($root)
$settingsObject=[ordered]@{version=1;exe=$exe;sources='binance,binance-futures,bybit,bybit-futures,okx,okx-futures';segment_seconds=$SegmentSeconds;budget_gib=$BudgetGiB}
if (Test-Path -LiteralPath $config) {
    $old=Get-Content -LiteralPath $config -Raw | ConvertFrom-Json
    foreach ($k in $settingsObject.Keys) {
        if ($old.$k -ne $settingsObject[$k]) { throw "Config differs: $k. Use the original settings or a new DataRoot." }
    }
} else {
    $bytes=[Text.Encoding]::UTF8.GetBytes(($settingsObject | ConvertTo-Json))
    $f=[IO.File]::Open($config,[IO.FileMode]::CreateNew,[IO.FileAccess]::Write,[IO.FileShare]::None)
    try { $f.Write($bytes,0,$bytes.Length); $f.Flush($true) } finally { $f.Dispose() }
}
if (Test-Path -LiteralPath $pause) { Remove-Item -LiteralPath $pause }
$identity=[Security.Principal.WindowsIdentity]::GetCurrent().Name
# Use the GUI-subsystem interpreter directly, not a hidden console wrapper.
$arguments='"'+$worker+'" --root "'+$root+'"'
if ($root.Contains('"') -or $worker.Contains('"') -or $root.EndsWith('\')) { throw 'Unsupported path for task arguments.' }
$taskAction=New-ScheduledTaskAction -Execute $pythonw -Argument $arguments -WorkingDirectory $repo
$trigger=if ($AtBoot) { New-ScheduledTaskTrigger -AtStartup } else { New-ScheduledTaskTrigger -AtLogOn -User $identity }
$retry=New-ScheduledTaskTrigger -Once -At (Get-Date).AddMinutes(5) -RepetitionInterval (New-TimeSpan -Minutes 5)
$settings=New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -ExecutionTimeLimit ([TimeSpan]::Zero) -StartWhenAvailable -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1)
if ($AtBoot) {
    # Before sign-in requires a network-capable password logon. Never run
    # user-writable checkout code as SYSTEM or elevated administrator.
    $cred=Get-Credential -UserName $identity -Message 'Windows account password for unattended boot task (local only; not PIN)'
    if (-not $cred -or $cred.UserName -ne $identity) { throw 'Use the current Windows account.' }
    $secret=$cred.GetNetworkCredential().Password
    try {
        Register-ScheduledTask -TaskName $name -Action $taskAction -Trigger @($trigger,$retry) -Settings $settings -User $identity -Password $secret -RunLevel Limited -Description 'Read-only BTC market archive; no console' | Out-Null
    } finally { $secret=$null; $cred=$null }
} else {
    $principal=New-ScheduledTaskPrincipal -UserId $identity -LogonType Interactive -RunLevel Limited
    Register-ScheduledTask -TaskName $name -Action $taskAction -Trigger @($trigger,$retry) -Settings $settings -Principal $principal -Description 'Read-only BTC market archive; no console' | Out-Null
}
Start-ScheduledTask -TaskName $name
Write-Output "Installed: $name"
Write-Output "Data root: $root"
Write-Output 'Start requested; use Status to verify. Archives are never automatically deleted.'
