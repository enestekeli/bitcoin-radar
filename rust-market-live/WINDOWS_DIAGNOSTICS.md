# Windows live diagnostics

Build release, then from repo root:

    powershell -ExecutionPolicy Bypass -File scripts/rust_live_diagnostics.ps1 -Seconds 120 -Sources all

Or, without public network:

    powershell -ExecutionPolicy Bypass -File scripts/rust_live_diagnostics.ps1 -Synthetic -Events 10000

Each invocation uses a unique new directory under diagnostics/ (or
-OutputRoot). Includes stdout/stderr, process host-samples.csv at roughly
one-second intervals, host-summary.json, and capture/report.json (live)
or capture/benchmark.json (synthetic). The native exit code propagates.
CPU percentage is normalized to logical processor capacity, private bytes
and working set are different measures, and sampled peaks are lower
bounds. A short process may produce few samples; null means unmeasured.
No real orders or keys. The script only stops its own child on an
interrupted invocation; such a capture is not complete. Does not change
the collector or main Python system. Windows CI exercises the synthetic
200-event smoke path; real-machine measurements still required.
