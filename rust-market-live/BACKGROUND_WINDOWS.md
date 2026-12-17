# Windows silent background capture

From the repository root, build the release executable, then install:

    cargo build --manifest-path rust-market-live/Cargo.toml --locked --release
    powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\background_collector.ps1 -Action Install

The scheduled task launches pythonw.exe directly (GUI subsystem), which
starts Rust with CREATE_NO_WINDOW. No recurring console windows. The
default runs under the current non-elevated Windows account at sign-in,
and starts immediately after registration. To request before-sign-in
startup instead, add -AtBoot during initial installation (local Windows
account password prompt, not PIN; Task Scheduler stores the credentials;
registration may require appropriate local rights). No SYSTEM execution,
API credentials or orders. Default 600s independent six-source epochs;
five-minute periodic task trigger recovers an exited worker, and
IgnoreNew prevents duplicate task instances. A worker lease and Rust
rotation lock are independent. Resume preserves interrupted prefixes.

    powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\background_collector.ps1 -Action Status
    powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\background_collector.ps1 -Action Pause
    powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\background_collector.ps1 -Action Resume
    powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\background_collector.ps1 -Action Uninstall

Pause disables future starts and finishes the active epoch (up to 10 min
plus shutdown); no forced child termination in normal pause. Uninstall
only after worker stops; keeps all files. Power loss or task termination
can interrupt an epoch. Separate monotonic origins and reconnects must
never be treated as seamless book coverage. Last attempt stdout/stderr
are overwritten; per-epoch report/raw/normalized/health files preserved.

Default root diagnostics/background-capture, logical 64 GiB budget for
rotation, conservative 15 GiB + 32 MiB next-epoch reservation and 5 GiB
additional free space. On disk pressure the worker waits and rechecks,
not deleting data. Use -DataRoot 'D:\BTC-Archive' -BudgetGiB 128 at
installation if appropriate; repeat -DataRoot for management commands.
The rotation plan is immutable: do not modify config or move a running
archive. New root required for changing rotation settings. Sleep/offline
periods cannot collect market data. Logical usage is not a filesystem
quota. No automatic compression/retention yet; storage will eventually
need operator action, and 10,000-epoch rotation cap applies.
Status distinguishes process completion from reported stream health;
not exchange completeness. Windows CI checks syntax and status and
Python tests cover accounting and plan validation; real scheduled task
registration/reboot/window behavior must be verified on the user's PC.

## Opt-in lossless compaction (P0 storage)

Only enable after pulling and passing tests. Pause the task and confirm
worker and Rust child have exited before Resume reloads the updated worker.
Create an empty compact.enabled marker in the data root (not rotation):

    New-Item diagnostics/background-capture/compact.enabled -ItemType File -Force

Worker attempts up to two older closed segments per epoch, before new
capture starts, excluding newest and interrupted/incomplete segments.
No change to immutable plan or existing Rust executable. This adds an
unmeasured inter-epoch gap; measure ratio and gap on real data. ZIP
Deflate level 3 uses Python stdlib; Zstandard is a future optimization,
not an assumed compression ratio. Original raw AND normalized bytes
preserved: full member SHA-256 roundtrip and archive digest verified,
manifest published before reclaim; each original rechecked before unlink.
Crash mid-reclaim can resume; corrupt archive or changed original blocks
reclaim. Reports, metadata and segment numbers stay in place. No automatic
expiry or deletion of unique observations. Disable by removing marker.
Do not run compaction independently alongside the worker or edit archive
files. Compaction status is reported in collecting status; errors do not
hide disk admission. Backup remains necessary; no crash-atomic directory
fsync or hardware failure guarantee.

Restore to NEW external directory for independent audit and reconciliation:

    py -3.12 scripts/archive_compact.py diagnostics/background-capture/rotation/segment-000000 diagnostics/restored-000000

Verify restored bytes before research; existing rotation research and
walk-forward commands still require uncompressed raw paths and do not
yet transparently consume compacted segments. Never restore inside the
rotation tree. Restored copies need additional disk space. No raw
deletion outside verified lossless compaction.
