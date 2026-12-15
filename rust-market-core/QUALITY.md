# Offline receipt-time quality and benchmark

TimedBook adds monotonic receipt timestamps, explicit stale/warming states,
snapshot coverage bounds and exact u128 band notionals (scale squared).
Duplicate updates never refresh age. Backsteps and invalid book updates
reset state. An incomplete band is reported as such; downstream code must
not treat its partial notionals as an imbalance signal. Overflow rejects
metrics. Metrics are a read-only snapshot, not end-to-end latency.

The integer scale and capacity contract remain intentionally narrower than
Python Decimal. No exchange clock or measured network delay is asserted.
The existing cross-language differential test compares book states only;
metrics tests independently cover known exact boundary/quantity cases.
Real captured data, cross-language metric parity, exchange clock alignment
and a live collector are still required.

Run cargo run --locked --release --bin book_bench for an isolated 100k
update benchmark (p50/p95/p99 and throughput). This is not an apples-to-apples
Python comparison, not network/metrics/IPC/disk throughput and not a production
SLO. CI records the result without a noisy machine-speed pass/fail threshold.
The default Python runtime is unchanged.
