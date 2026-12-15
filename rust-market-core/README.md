# Rust market core — isolated pilot

This dependency-free crate is an offline experiment, not an alternative live
collector. No Python integration, network, orders, signals or changes to
existing research protocols. Python remains authoritative.

Scope: unsigned decimal price/quantity at exact 1e-8 scale, BTCUSDT spot
snapshot and depth sequence bridge, deterministic ordered book, fail-closed
gap/cross/duplicate/capacity checks. The decimal and delta-size contracts
are intentionally stricter than Python Decimal. Unsupported input rejects
rather than rounding. The crate does not yet model receipt time, freshness,
snapshot coverage boundaries, depth metrics, trade flow or archival parity.

Run cargo test --locked from this directory. The deterministic Rust unit
tests are not cross-language equivalence evidence. Before any live integration:
1. Freeze source contracts, then replay identical Python/Rust fixtures and
   captured events; compare states, errors and metrics at every accepted event.
2. Implement explicit clock/freshness and snapshot coverage semantics.
3. Benchmark throughput and p50/p95/p99 latency on equal workloads, including
   conversion/IPC costs; no speedup is claimed yet.
4. Add shadow-only integration, test reconnects, overflow and loss accounting,
   and require verified real captures before changing the default runtime.

Keep this pilot separate from validated research data and current runtime.
