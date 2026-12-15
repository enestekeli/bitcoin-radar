# P3.1 cold-path raw Parquet + Zstd

Audit a completed V2 raw archive independently first:
    python scripts/rust_capture_audit.py capture.jsonl

Then:
    cargo run --release --manifest-path rust-market-live/Cargo.toml -- --pack-raw capture.jsonl NEW-pack-dir
    cargo run --release --manifest-path rust-market-live/Cargo.toml -- --verify-packed NEW-pack-dir
    cargo run --release --manifest-path rust-market-live/Cargo.toml -- --unpack-raw NEW-pack-dir NEW-restored.jsonl

Parquet 57.0.0 low-level writer with Zstd level 3; seq, session, receipt
wall/monotonic timestamps, kind, and exact raw line bytes including
whitespace and line endings. Raw payload remains embedded, not fully
columnar trade/quote fields yet. No precision loss or recomputation.
Row groups max 2048 rows / about 8MiB raw lines (one maximum-size line can
exceed by one byte). Original 512MiB cap. Post-write readback recomputes
SHA-256, verifies index columns against raw lines, checks lifecycle and
counts. Manifest is published last after flush and sync; never delete
source. No overwrite. Failed packing leaves uncommitted directory.
Unpack verifies before creation and again while restoring; interrupted
restore may leave a partial destination, audit it before use. Manifest
digest detects accidental changes, not malicious rewriting of both
manifest and data. No full source-specific acceptance replay, no
untrusted Parquet sandbox, no crash-atomic directory fsync guarantee.
No live-path compression, rotation, storage benchmark or real archive
measurements yet. New dependency pinned at direct version; transitive
Cargo.lock still pending. Synthetic fixtures include multiple groups,
CRLF, high precision raw strings, incomplete input, tampered manifest.
