# P2.3 Point-in-time metadata and exact conversions

Before capturing market data (not after):
    cargo run --release --manifest-path rust-market-live/Cargo.toml -- --instrument-meta NEW-meta.json

Independent OKX and Bybit public requests; retain raw bodies, receipt wall
time, URL, validation result. Partial failures recorded; nonzero exit if
either fails. No live CI requests. Then capture and normalize as usual:
    cargo run --release --manifest-path rust-market-live/Cargo.toml -- --enrich normalized.jsonl NEW-meta.json NEW-enriched.jsonl

Metadata must have been observed no later than the row receipt and at
most one hour earlier. This is a conservative local receipt-time policy,
not exchange effective-time history or calibrated clock proof. Raw REST
response revalidated; no default multiplier, no future backfill. OKX
linear BTC-valued contract multiplier = ctVal * ctMult; convert trade,
visible depth size, and OI to BTC with exact checked decimal math. Preserve
original quantities and provider OI BTC field; do not equate them blindly.
Bybit funding period comes from instrument fundingInterval (minutes).
OKX uses current/next funding timestamp difference, labeled as interval
evidence; may differ from the actual rate's effective settlement interval
if schedule changes. Hyperliquid uses documented hourly period. Binance
period remains unknown. 8h simple rate equivalent is an exact rational:
(rate * 28800) / period_seconds. It is not realized funding, compounded
return, annualization, or prediction. Unsupported precision/overflow
fails rather than rounding. Missing/stale metadata counted; no zero fill.
No FX conversion, no automatic history or metadata rotation, no live
integration, no orders. Input/output bounded; new file only; incomplete
output lacks terminal. New enrichment_version marker, original source
identity preserved. Raw normalization is not accepted-event replay.

References:
https://www.okx.com/docs-v5/en/
https://www.okx.com/help/how-can-i-do-derivatives-trading-with-the-jupyter-notebook
https://bybit-exchange.github.io/docs/v5/market/instrument
