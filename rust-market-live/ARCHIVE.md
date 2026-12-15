# Capture v2 and independent audit

Every record has a version, contiguous enqueue sequence, session ID, receipt
wall and monotonic clocks and original raw text. A run begins with source
metadata and ends with aggregate collector counts. Failed archive enqueue
or writer failure is fatal; a crash or interruption may leave an incomplete
prefix. No terminal marker is attempted after a detected archive failure.
A terminal marker alone does not prove durable storage or exchange coverage.

From repository root: python scripts/rust_capture_audit.py CAPTURE.jsonl
The streaming, read-only audit checks format, sequence, session lifecycle,
clock ordering, source metadata and aggregate counter bounds; reports SHA256
of bytes read, malformed payload counts and interrupted sessions. It rejects
v1 files rather than guessing their completeness. Exit zero indicates
structurally complete capture with some accepted depth and trades, NOT a
quality pass. Source-event continuity and accepted-event replay are separate
future work. Hash is a fingerprint, not authentication or proof of prior
integrity without a trusted saved hash. Raw files remain uncompressed.

The collector is still an opt-in one-hour/512MiB pilot and does not replace
the Python runtime. No live exchange test is performed by this CI.
