# Hyperliquid native BTC perpetual pilot

Run: cargo run --release --manifest-path rust-market-live/Cargo.toml -- NEW.jsonl 120 hyperliquid

Public mainnet l2Book, trades, activeAssetCtx. Separate USDC-collateral
perpetual identity (BTC oracle denominated in USDT; no FX conversion).
Book snapshots with visible levels only, not incremental full depth.
Trade composite identity (time, coin, tid) checked within each batch,
not global monotonic IDs or complete market coverage. Context supplies
mark/oracle/funding/OI; no provider event timestamp in documented context,
so receipt time only. Raw high-precision funding and OI preserved.
Index counter means oracle observation, not a separate executable quote.
Hourly funding must not be compared to 8h rates without normalization.
Public liquidation feed not implemented; no inference from trade sizes.
Ack deadlines, 25s ping, reconnect and same bounded archive.
No account subscription, keys, orders or live connection verification.
Structural audit supports source identity and counters, not exact replay.

References:
https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions
https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/timeouts-and-heartbeats
https://hyperliquid.gitbook.io/hyperliquid-docs/trading/contract-specifications
