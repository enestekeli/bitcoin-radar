# Native Rust public market capture pilot

Opt-in binary, separate from the Python application. Read-only public feeds.
No keys, real orders or production eligibility claim.

## Build

    rustup toolchain install 1.100.1 --profile minimal
    cargo +1.100.1 build --locked --release --manifest-path rust-market-live/Cargo.toml

Use the binary in target/release (radar-market-live.exe on Windows).
Examples below assume it is on PATH. Every output file or directory
must be new unless an explicit resume command is used.

## Capture

    radar-market-live raw.jsonl 60
    radar-market-live --multi run-dir 120 binance,binance-futures
    radar-market-live --rotate new-root 120 3 binance 64

Single capture duration 1–3600s; rotation uses independent sessions
and is not seamless. Modes: binance, binance-futures, okx, okx-futures,
bybit, bybit-futures, coinbase, kraken, hyperliquid, deribit-options.
Coverage differs by source; sampled books, liquidations and options
must not be interpreted as complete executable liquidity.

Raw V2 preserves provider payloads with receipt wall and relative
monotonic timestamps, session markers and bounded storage. The
asynchronous normalization/quality worker can fail independently.
Interrupted files may lack a terminal marker. Never infer completeness
from file presence.

## Validate

    python scripts/rust_capture_audit.py raw.jsonl
    radar-market-live --normalize raw.jsonl normalized.jsonl
    python scripts/verify_normalization.py raw.jsonl normalized.jsonl
    radar-market-live --quality normalized.jsonl quality.json

Further commands and limitations:

- [Supervisor](SUPERVISOR.md), [rotation/recovery](ROTATION.md), [storage](STORAGE.md)
- [Archive](ARCHIVE.md), [normalization](NORMALIZE.md), [lineage](PROVENANCE.md)
- [Live quality](LIVE_QUALITY.md), [telemetry](LIVE_TELEMETRY.md)
- [Clock probes](CLOCK_PROBE.md), [host clock](HOST_CLOCK.md)
- [Trade reconciliation](RECONCILIATION.md), [book parity](BOOK_PARITY.md)
- [Loss regimes](LOSS_REGIMES.md), [instrument metadata](INSTRUMENT_META.md), [FX](FX.md)
- [Cross venue](CROSS_VENUE.md), [Windows diagnostics](WINDOWS_DIAGNOSTICS.md)
- [Reliability benchmark](RELIABILITY_BENCH.md), [CI policy](CI_POLICY.md)

Linux/Windows offline CI uses a committed Cargo.lock. Synthetic stress
tests do not measure live network throughput, capture completeness or
order execution. Real exchange validation is still outstanding.
