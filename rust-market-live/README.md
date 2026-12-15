# Native Rust Binance spot capture pilot

Separate opt-in binary; existing Python and Rust offline core remain unchanged.
Public BTCUSDT Binance combined depth@100ms/aggTrade plus REST snapshot.
Connect first, buffer depth while asynchronously loading snapshot, apply in
receipt order, validate sequence, reset on gaps and reconnect with backoff.
Trade flow starts on each connection. Separate raw exchange timestamps,
receipt wall milliseconds and process-relative monotonic nanoseconds.
No API keys, orders or strategy execution.

Usage from repository root:
    cargo run --release --manifest-path rust-market-live/Cargo.toml -- NEW.jsonl 60

Duration 1–3600 seconds, new file only. Archive writer has a bounded queue
and 512 MiB file budget; queue or disk failure stops capture (partial file may
remain). Raw text is preserved inside JSONL strings, not rewritten market
payloads. No compression, disk reserve check, rotation, durable manifest,
or crash-safe completeness proof yet. Interrupted sessions are marked;
a process crash may leave no terminal marker. No archive replay importer yet.
Coarse time checks are not measured one-way latency. Status output is
sampled, not a trading signal. No claim of continuous coverage or accuracy
from a successful short run. Network and regional availability unverified.

CI is offline and checks parsing, book bridge/gap, raw archive round-trip and
compilation on Windows/Linux. First CI generates and uploads a dependency
lockfile; commit and review that lockfile before promoting this pilot. Until
then dependency resolution is not reproducible across runs. No live network
test runs automatically.
