# Local prospective operation (shadow only)

Windows: from the repository folder, pull the latest reviewed commit, then run:

```powershell
git pull --ff-only
.\setup.ps1
.\start.ps1 -ResearchStress
```

This accelerated integration test uses a temporary database, synthetic candles and fake time, not live or historical market data. It does not touch the real opportunities database. For the actual observation process, stop any previous app instance normally, then run:

```powershell
.\start.ps1 -ResearchObserve
```

The app must remain running to observe signals. Browser can be closed; stopping the process or sleeping the PC interrupts polling. The fixed protocol starts 2026-12-10 00:00 UTC (03:00 Türkiye time) and ends 2027-03-10 00:00 UTC. No observations before the start count. No real orders are supported. Do not run concurrent instances or delete the SQLite file. From a separate PowerShell window in the same repository:

```powershell
.\start.ps1 -ResearchReview
```

Review reports coverage and missing observations, not strategy returns. The resolver can recover an exact matured closing price after restart but cannot reconstruct missed real-time decisions or missing initial bid/ask mid. The existing two-hour soak test remains useful for live connectivity; the synthetic full-window replay does not substitute for it.

Do not enable automatic paper execution or alter frozen protocol parameters for this research. No promotion authorization, no independent validation, and no proven edge.

The explicit research launcher sets a process-scoped shadow flag. It overrides any inherited automatic paper enable setting and blocks manual virtual order submissions. Existing paper balances remain unchanged. The normal app mode is unchanged. The local HTTP listener binds before collectors are started so an ordinary occupied-port failure happens before data collection. Check runtime mode in a second window with `Invoke-RestMethod http://127.0.0.1:8766/api/research-status | ConvertTo-Json -Depth 8`. The endpoint is a read-only snapshot of the observation database and the process mode, not a provider connectivity check. It does not establish live uptime or guarantee a minimum sample size.
