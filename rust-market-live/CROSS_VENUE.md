# P2 same-run cross-venue diagnostics

First capture with --multi and independently audit each raw file:
    python scripts/rust_capture_audit.py RUN/binance.jsonl
Then:
    cargo run --release --manifest-path rust-market-live/Cargo.toml -- --cross-venue RUN NEW-report.json

Only one completed supervisor run directory. Checks mode identity, file byte
length, record sequence and lifecycle, manifest shared clock anchor and
per-observation wall/monotonic agreement (250ms tolerance). These checks
are not cryptographic provenance or clock calibration. Failed sources
and options excluded. All selected comparable archives read in a bounded
streaming k-way receipt-time merge; no future peer or same-time tie.
Peer receipt age <=500ms; apparent source timestamp age -100..2000ms.
Reset latest observations on session boundaries, clock violations or
normalization rejection. No carry across runs. Missing/unrepresentable
price/time omitted. Quotes use visible snapshot midpoint only, no deltas
or reconstructed full book; Binance spot snapshot without time not used.
Trades use most recent exchange timestamp within each received batch.
Mark observations remain distinct. USD spot, USDT spot, USDT perpetual
and Hyperliquid USDC-collateral perpetual separate; no currency conversion,
no spot/futures basis mixing. Hyperliquid alone has no same-group peer.
Reported symmetric absolute price difference in bps (integer arithmetic,
histogram floored to 1bps and saturated at 1000bps, overflow count).
Counts >5/10/25bps are diagnostic, not evidence of corrupt exchange data.
Event-weighted samples, not independent/time-weighted. Coinbase quote
timestamp is last trade time; not a calibrated quote clock. Raw candidates
are not acceptance replay. File size caps and bounded peer state; no
live network or trading, no strategy. Report written exclusively; exit
nonzero if no eligible comparisons. Source failures are explicit exclusions.
