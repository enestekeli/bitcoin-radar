# Coinbase Exchange spot pilot

Run: cargo run --release --manifest-path rust-market-live/Cargo.toml -- NEW.jsonl 60 coinbase

Public BTC-USD ticker, matches and heartbeat. USD is not USDT.
Ticker is a best bid/ask observation on trade updates, not a complete L1
update stream or full book. Legacy depth counter means ticker frames here.
Match side is maker side. Initial last_match is an anchor, not a new trade.
Consecutive received match IDs are checked; gaps/duplicates end the session.
Heartbeats are retained for offline comparison; no REST backfill or
cross-channel completeness claim. Initial ticker may be historical.
RFC3339 parsed using chrono; raw precision retained. Strict schema rejects
unknown message shapes and may need adjustments after real capture.
Archive v2 remains bounded and uncompressed. No live verification,
cross-venue price comparison, unified process manager or Python integration.
CI generates dependency lockfile; it is not yet committed.

References: https://docs.cdp.coinbase.com/exchange/websocket-feed/channels
https://docs.cdp.coinbase.com/exchange/websocket-feed/overview
