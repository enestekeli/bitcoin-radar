# P2 offline data quality diagnostics

After capture, run the independent Python raw structural auditor, then:
    cargo run --release --manifest-path rust-market-live/Cargo.toml -- --normalize capture.jsonl normalized.jsonl
    cargo run --release --manifest-path rust-market-live/Cargo.toml -- --quality normalized.jsonl quality.json

Input is one normalized source archive with a valid terminal marker and
matching record counters, source identity, session lifecycle and monotonic
sequence. Output must not exist. Reports per-type frame/row counts, signed
apparent age and intra-session receipt interval P50/P95/P99 (nearest rank,
millisecond bins saturated at +/-60s with overflow counts). Apparent age
is NOT network latency. Negative values are retained; local wall vs
monotonic jumps >100ms are flagged, not calibrated. Age thresholds are
diagnostic defaults, not exchange guarantees (2s quotes/books, 5s trades/
metrics/liquidations, 30s other); sparse channels and Coinbase last-trade
time may naturally look old. Options rows have no event timestamp used;
8h OI delay counted separately. Missing exchange timestamps stay missing.
Last 100k unique trade keys FIFO per source/run, HL composite time+tid;
repeats are observations, not proven duplicated executions; eviction
limits coverage. Binance raw candidate depth chain checks (no buffering
or reconstruction; pre-snapshot events may produce false gap signals).
Quote check uses exact eight-decimal core only; unsupported precision is
reported as unassessable. Snapshot best levels assumed first, not validated
ordering here. No delta-side cross comparison. Reports interrupted
sessions, source errors and mapping rejections without a misleading score.
Exit 0 means report generated, not data passed; invalid inputs fail.
No cross-source alignment, exchange clock calibration, accepted-event
replay, live integration, trade signals or completeness proof.
2GiB input, 32MiB line, bounded histograms and duplicate cache.
