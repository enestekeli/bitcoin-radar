# P1 offline common observation schema

Run a capture, then independently audit it:
    python scripts/rust_capture_audit.py capture.jsonl

Normalize with a NEW output file:
    cargo run --release --manifest-path rust-market-live/Cargo.toml -- --normalize capture.jsonl normalized.jsonl

All ten modes, V2 input. One normalized record per raw envelope, with source
metadata, raw sequence, session, wall/monotonic receipt stamps, type and typed
payload. Batches retain rows rather than flattening or conflating counts.
Exact decimals are strings; no f64 conversions. RFC3339 source timestamps
retain the original value on trades; millisecond projection is explicitly
a projection. No exchange timestamp is invented for asset context or snapshots
without one. USD, USDT and BTC option premiums remain distinct. Hyperliquid
BTC perpetual is USDC collateral, USDT-denominated. OKX swap sizes remain
contracts, not BTC; no contract multiplier or FX conversion yet.
Maker/taker semantics are separated; Hyperliquid raw side retained with
unknown aggressor. Bybit position side and bankruptcy price are not a trade
side/price; Binance liquidation samples are marked as sampled.
Book delta zeros retained; not a reconstructed executable order book.
Funding rate fractions preserved; only documented HL period assigned, no
rate annualization or carry-forward. Missing metric fields stay null.
Deribit OI delay 28800 seconds, IV percent distinct from funding fraction.

This is a candidate observation mapping, NOT independent replay of accepted
collector state. Controls, initial snapshots, and raw rejected events may
be present. Structural envelope and lifecycle checks do not replace the
Python audit or full source validation. Unknown/unmappable payloads become
explicit rejected rows; command exits nonzero if any. Input never modified.
Output must not exist; missing normalization_end means incomplete output.
512MiB input, 8MiB line, 2GiB output caps. No automatic merge or live output,
no compression, no trading integration. Test fixtures are synthetic.
