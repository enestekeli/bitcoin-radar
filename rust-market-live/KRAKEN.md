# Kraken spot v2 pilot

Run: cargo run --release --manifest-path rust-market-live/Cargo.toml -- NEW.jsonl 60 kraken

Public BTC/USD ticker (BBO price-change trigger) and trade updates.
Subscription acknowledgments and idle timeout, heartbeat and market status.
JSON number lexemes preserved with serde_json arbitrary_precision; fixed
point accepts only the existing strict scale/format, rejects unsupported
exponent notation or precision rather than silently rounding. Original raw
messages archived. Initial ticker snapshot may be old; trade snapshot is
disabled. Trade side is taker side. Frames counted, not individual fills.
Within-batch duplicate IDs checked; no cross-batch continuity assertion,
no full book reconstruction, no measured live connectivity or latency.
V2 structural audit extended; USD kept distinct from USDT.

References:
https://docs.kraken.com/api/docs/websocket-v2/ticker
https://docs.kraken.com/api/docs/websocket-v2/trade
https://docs.kraken.com/api/docs/websocket-v2/status
