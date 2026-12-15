# Bybit USDT perpetual pilot

Run: cargo run --release --manifest-path rust-market-live/Cargo.toml -- NEW.jsonl 120 bybit-futures

Separate public linear endpoint; BTCUSDT orderbook.1, publicTrade,
tickers and allLiquidation. Shared spot validation/heartbeat. Ticker
snapshot required before delta; counts only fields actually present, not
carried-forward values. No merged ticker or freshness proof yet. Funding
and OI text retain high precision. Both-sided OI and optional single-sided
OI remain distinct in raw payload; no normalization. Liquidation S denotes
position side, p bankruptcy price, v executed size. Counts liquidation
frames, not events; no measured lossless coverage or deduplication across
frames. The provider describes 500ms all-liquidation batches. Level-one
book excludes RPI and is not full depth. No live verification, no orders.
Source-specific archive audit bounds counters, not independent replay.

References:
https://bybit-exchange.github.io/docs/v5/websocket/public/orderbook
https://bybit-exchange.github.io/docs/v5/websocket/public/ticker
https://bybit-exchange.github.io/docs/v5/websocket/public/all-liquidation
