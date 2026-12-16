# Windows host measurement for read-only Rust capture. No keys or orders.
[CmdletBinding()]
param(
    [ValidateRange(10,3600)][int]$Seconds=120,
    [ValidatePattern('^(all|[a-z-]+(,[a-z-]+)*)$')][string]$Sources='all',
    [string]$OutputRoot='diagnostics',
    [switch]$Synthetic,
    [ValidateRange(2,100000)][int]$Events=10000
)
$ErrorActionPreference='Stop'
if ($Synthetic -and ($Events % 2 -ne 0)) { throw 'Synthetic event count must be even.' }
$repo = Split-Path -Parent $PSScriptRoot
$exe = Join-Path $repo 'rust-market-live\target\release\radar-market-live.exe'
if (-not (Test-Path -LiteralPath $exe -PathType Leaf)) { throw 'Build the Rust release executable first.' }
$root = [System.IO.Path]::GetFullPath($OutputRoot)
[void][System.IO.Directory]::CreateDirectory($root)
$name = 'run-' + (Get-Date -Format 'yyyyMMdd-HHmmss') + '-' + ([guid]::NewGuid().ToString('N').Substring(0,8))
$dir = Join-Path $root $name
[void](New-Item -ItemType Directory -Path $dir -ErrorAction Stop)
$stdout=Join-Path $dir 'stdout.log'
$stderr=Join-Path $dir 'stderr.log'
$argv = if($Synthetic){ @('--pipeline-bench',"$Events",'capture') } else { @('--multi','capture',"$Seconds",$Sources) }
$logical=[Environment]::ProcessorCount
$samples=New-Object 'System.Collections.Generic.List[object]'
$timer=[Diagnostics.Stopwatch]::StartNew()
$p=$null
$interrupted=$false
$prevCpu=$null
$prevTime=$null
$exitCode=$null
$outFile=$null
$errFile=$null
$outCopy=$null
$errCopy=$null
$logError=$null
try {
    # Own the actual Process handle instead of resolving a PID after exit.
    # Drain both redirected byte streams concurrently to avoid pipe deadlocks.
    $outFile=[System.IO.File]::Open($stdout,[System.IO.FileMode]::CreateNew)
    $errFile=[System.IO.File]::Open($stderr,[System.IO.FileMode]::CreateNew)
    $psi=New-Object System.Diagnostics.ProcessStartInfo
    $psi.FileName=$exe
    # All argv tokens are fixed literals, validated source names or integers.
    $psi.Arguments=$argv -join ' '
    $psi.WorkingDirectory=$dir
    $psi.UseShellExecute=$false
    $psi.CreateNoWindow=$true
    $psi.RedirectStandardOutput=$true
    $psi.RedirectStandardError=$true
    $p=[System.Diagnostics.Process]::Start($psi)
    $outCopy=$p.StandardOutput.BaseStream.CopyToAsync($outFile)
    $errCopy=$p.StandardError.BaseStream.CopyToAsync($errFile)
    while (-not $p.HasExited) {
        try {
            $p.Refresh()
            $now=$timer.Elapsed.TotalSeconds
            $cpu=$p.TotalProcessorTime.TotalSeconds
            $rss=$p.WorkingSet64
            $private=$p.PrivateMemorySize64
            $threads=$p.Threads.Count
            $pct=$null
            if ($null -ne $prevCpu -and $now -gt $prevTime -and $cpu -ge $prevCpu) {
                $pct=[Math]::Round(100*($cpu-$prevCpu)/($now-$prevTime)/$logical,3)
            }
            $samples.Add([pscustomobject]@{
                elapsed_seconds=[Math]::Round($now,6); cpu_seconds=$cpu; cpu_percent_host_capacity=$pct
                working_set_bytes=$rss; private_bytes=$private; thread_count=$threads
            })
            $prevCpu=$cpu; $prevTime=$now
        } catch {
            if (-not $p.HasExited) { throw }
        }
        [void]$p.WaitForExit(1000)
    }
    $p.WaitForExit()
    $exitCode=$p.ExitCode
} finally {
    if ($null -ne $p -and -not $p.HasExited) {
        $interrupted=$true
        # Explicitly stop only the process started by this script.
        # Such a capture is incomplete and must be recovered as a prefix.
        try { $p.Kill() } catch { if (-not $p.HasExited) { throw } }
        [void]$p.WaitForExit(5000)
    }
    # Collect the actual child status and finish both log streams before publishing.
    try {
        if ($null -ne $p -and $p.HasExited) { $exitCode=$p.ExitCode }
        foreach ($copy in @($outCopy,$errCopy)) {
            if ($null -ne $copy) {
                if (-not $copy.Wait(10000)) { throw 'Redirected log drain timed out.' }
                [void]$copy.GetAwaiter().GetResult()
            }
        }
    } catch { $logError=$_.Exception.Message }
    finally {
        if ($null -ne $p) { $p.Dispose() }
        if ($null -ne $outFile) { $outFile.Dispose() }
        if ($null -ne $errFile) { $errFile.Dispose() }
    }
    $timer.Stop()
    if ($samples.Count -gt 0) {
        $samples | Export-Csv -LiteralPath (Join-Path $dir 'host-samples.csv') -NoTypeInformation -Encoding UTF8
    }
    $cpuValues=@($samples | Where-Object {$null -ne $_.cpu_percent_host_capacity} | ForEach-Object {$_.cpu_percent_host_capacity})
    $summary=[ordered]@{
        version=1; mode=if($Synthetic){'synthetic_disk'}else{'live'}
        process_exit_code=$exitCode; interrupted=$interrupted; log_error=$logError
        elapsed_seconds=$timer.Elapsed.TotalSeconds; logical_processors=$logical; sample_count=$samples.Count
        sampled_peak_working_set_bytes=if($samples.Count){($samples | Measure-Object working_set_bytes -Maximum).Maximum}else{$null}
        sampled_peak_private_bytes=if($samples.Count){($samples | Measure-Object private_bytes -Maximum).Maximum}else{$null}
        sampled_peak_threads=if($samples.Count){($samples | Measure-Object thread_count -Maximum).Maximum}else{$null}
        sampled_mean_cpu_percent_host_capacity=if($cpuValues.Count){($cpuValues | Measure-Object -Average).Average}else{$null}
        sampled_peak_cpu_percent_host_capacity=if($cpuValues.Count){($cpuValues | Measure-Object -Maximum).Maximum}else{$null}
        collector_report=if($Synthetic){'capture/benchmark.json'}else{'capture/report.json'}
        scope='Sampled process metrics, not whole-system usage or network latency. Peaks may miss brief spikes. Collector success is separate.'
    }
    $summary | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath (Join-Path $dir 'host-summary.json') -Encoding UTF8
    Write-Host "Diagnostics: $dir"
}
if ($null -eq $exitCode -or $null -ne $logError -or $interrupted) { exit 1 }
exit $exitCode
