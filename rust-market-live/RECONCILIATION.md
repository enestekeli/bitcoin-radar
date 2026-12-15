# P0.9–P0.10 provider reconciliation (v1)

This is an offline, read-only comparison of Binance BTCUSDT spot or
USD-M perpetual aggregate-trade raw V2 captures to the provider's daily
aggTrades ZIP and published CHECKSUM. It is **not independent ground
truth**, an accepted-event replay, or a research eligibility decision.
A completed daily ZIP may not be published immediately.

Official archive format and timestamp precision:
https://github.com/binance/binance-public-data
https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md

Example (PowerShell, substitute the UTC day and paths of your capture):

    $day = "2026-12-14"
    $name = "BTCUSDT-aggTrades-$day.zip"
    $url = "https://data.binance.vision/data/spot/daily/aggTrades/BTCUSDT/$name"
    Invoke-WebRequest $url -OutFile $name
    Invoke-WebRequest "$url.CHECKSUM" -OutFile "$name.CHECKSUM"
    python scripts/binance_reconcile.py --market spot --day $day --archive $name --checksum "$name.CHECKSUM" --capture capture-1/binance.jsonl capture-2/binance.jsonl --output reconciliation.json

For USD-M use futures/um instead of spot in the URL, --market
usdt_perpetual and binance-futures.jsonl. Keep each downloaded ZIP and
checksum version; rerun with a new output name if the provider revises
the archive. Downloading is deliberately separate; no network in tests.
A full UTC day is expected unless --start-ms/--end-ms specify a narrower
half-open exchange trade-time interval. Do not use a narrow interval to
hide outages. Only structurally completed capture files are accepted;
crash prefixes need a separate incomplete-data policy.

ZIP identity, SHA256, size limits, CSV member, ID and underlying trade-ID
spans, timestamps, price, quantity, maker flag are checked. Spot archive
microseconds are compared at milliseconds (current capture precision).
Reference holes, overlapping spans and timestamp regressions are
diagnostics and block exact-window status, not proof of upstream loss.
Futures archive/stream semantic differences must be investigated;
raw futures nq is not compared because daily ZIP lacks it.
SQLite scratch disk deduplicates cross-session and cross-capture IDs;
identical repetitions are counted, conflicting duplicates block exact
status. Memory is bounded by SQLite cache and 1440 minute bins; disk
and record budgets are explicit. No input modified or backfilled.

Reports contain ID presence, exact field match, USDT notional-weighted
presence and exact-match rates, four mismatch categories, largest
contiguous missing reference-ID run and minute range/volume/gap inputs.
Range is NOT realized volatility, and no equivalence test is claimed.
Reference rows outside the declared window are only used for within-day
archive integrity; live-only is defined by its own trade timestamp in the
window. Full-day continuity across days, independent REST sampling,
revision history automation, real exchange samples and volatility
association testing remain pending.

Exit 0: exact requested interval with reference/input checks.
Exit 2: comparison completed but not exact. Exit 1: invalid input/failure.
No real-time research or trading policy is enabled.
