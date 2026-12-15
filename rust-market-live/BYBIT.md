# Bybit spot raw collector

Run: cargo run --release --manifest-path rust-market-live/Cargo.toml -- NEW.jsonl 60 bybit
Uses public spot V5 orderbook.1.BTCUSDT and publicTrade.BTCUSDT.
Level one snapshots (documented 10ms push frequency, not measured latency),
trade batches (up to 1024), subscription acknowledgment, 20s heartbeat,
bounded raw capture and reconnect. Validates positive exact decimals,
instrument, timestamp, crossed book, trade batch ordering and within-batch
duplicate IDs. Same update ID may recur for snapshots; no gap-free sequence
claim, no cross-batch deduplication, no deeper book or CVD. Counts are frames,
not individual trades. Separate processes and files for each venue.
No changes to Python runtime or real orders. Live connectivity unverified.

References:
https://bybit-exchange.github.io/docs/v5/websocket/public/orderbook
https://bybit-exchange.github.io/docs/v5/websocket/public/trade
https://bybit-exchange.github.io/docs/v5/ws/connect
