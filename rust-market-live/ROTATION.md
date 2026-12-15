# P0.3 bounded rotation and crash-prefix recovery

    cargo run --release --manifest-path rust-market-live/Cargo.toml -- --rotate NEW-root 300 12 all 64
    cargo run --release --manifest-path rust-market-live/Cargo.toml -- --resume root 12
    cargo run --release --manifest-path rust-market-live/Cargo.toml -- --recover-raw stopped.jsonl NEW-recovery-dir

Rotation makes independent numbered supervisor runs (10–3600 seconds,
1–1440 per invocation, up to 10000 segments). Root plan immutable; OS
advisory exclusive lock held during rotation/resume, released on process
exit. Existing segment names never reused. Resume inspects earlier
segments without final supervisor report and records structural prefix
diagnostics in interrupted.json. Failed sources with final report do not
stop subsequent segments, but command reports degradation. No artificial
run_end, no overwrites/deletion, no append to old archives. Separate
monotonic origins and reconnects create possible gaps at boundaries;
not seamless live writer rotation. Hard raw and normalized caps still
apply; no early size-trigger rotation yet. Budget defaults to 64GiB
logical bytes, reserve 2.5GiB per selected source +32MiB overhead per
next segment and check filesystem free space. Conservative admission,
not filesystem quota or protection against concurrent external writes.
No automatic compression or retention. Explicit recovery copies valid
prefix byte-for-byte into new directory; digest and excluded suffix
length recorded; original unchanged. Stop writer first, offline only.
Recovery report does not prove exchange completeness or acceptance
replay. Partial output remains uncommitted if report publication fails.
No crash-atomic parent directory fsync guarantee; orphan .tmp may need
operator review. CI synthetic tests; real restart/long soak still needed.
