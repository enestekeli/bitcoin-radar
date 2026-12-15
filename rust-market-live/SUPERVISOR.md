# Bounded parallel capture supervisor

Run from repo root (output directory must NOT already exist; parent must exist):

    cargo run --release --manifest-path rust-market-live/Cargo.toml -- --multi capture-120 120 all

Or choose e.g. binance,okx,bybit-futures. Existing single-source CLI remains.
Each selected mode has an independent Tokio task, client, session lifecycle,
bounded queue and writer thread. All share one process Instant origin and
deadline; run.json anchors local wall time around that origin. Source
timestamps are not calibrated; no exchange-time synchronization claim.
Archive v2 files remain separate and auditable with existing Python auditor.
report.json is written after workers and writer flushes finish; failures
and panics have separate rows. Exit nonzero if any source lacks accepted
samples or errors. A successful row can still have interruptions or missing
optional channels; it does not mean gap-free coverage or real-time accuracy.
No credentials or trading. No live CI network call.

Each archive capped at 512MiB, each queue at 64 records and 16MiB serialized
payload (plus transient serialization, buffers, TLS/HTTP, and state).
Ten sources therefore allow up to 5GiB disk and 160MiB queued serialized
payload; not total RAM. Queue overflow stops that source rather than
silently dropping records. Writer joins use spawn_blocking. Disk writes
remain shared physical I/O; no isolation against disk exhaustion.
No rotation, compression, crash recovery or 24h daemon yet. Duration
1–3600 seconds; common deadline includes startup. On forced termination
report may be absent and incomplete archives must fail audit.
