# P0.4–P0.6 health, latency, stress

Every capture creates a bounded <raw>.health.jsonl journal at five-second
intervals. Tracks last mapped book/trade/mark or option catalog/chain
receipt (resets at session boundaries), raw counters, queue pressure,
normalization errors, source errors and interruptions. States warming_up,
observing, stale, degraded, stopped. Thresholds are diagnostic and
conservative, not expected market event rates or a trading signal.
Cumulative errors keep degraded state. Journal failure is reported;
health_monitor.ok refers to monitor IO, not stream health. Short stalls
can be missed. No automatic restart beyond existing session reconnection.

Local receipt-to-buffered raw write and receipt-to-buffered normalized
output histograms added, with P50/P95/P99 upper bounds. Includes queue
wait; not exchange-to-host network delay or per-record disk durability.
Flush/sync separately measured. No RSS/CPU samples or clock calibration
yet.

--stress 10000000 NEW.json
--stress 100000000 NEW.json
CPU-only mixed deterministic Binance depth/trade events: generation,
decode, exact core apply, normalization, bounded quality checks.
Checks all accepted counts, book best/sequence, trade ID and CVD,
candidate chain and duplicate counts. No real network, disk or full
multi-venue throughput claim. CI runs both independently in release.

--pipeline-bench 10000 NEW-dir
Actual bounded raw writer and quality worker with sync and disk output,
paced at 1000 offered synthetic events/s, no retry after queue failure,
reports end-to-end local buffered latencies and accounting. Does not
exercise WebSocket or actual accepted-state application; not saturation
test. Retains files locally; CI uploads report only. Full live soak,
actual network latency and clock calibration remain pending.
