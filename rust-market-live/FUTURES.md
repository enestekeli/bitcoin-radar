# Binance USD-M perpetual pilot

Run: cargo run --release --manifest-path rust-market-live/Cargo.toml -- NEW.jsonl 60 binance-futures

BTCUSDT perpetual public /market combined streams: markPrice@1s, aggTrade,
forceOrder. Raw market messages preserved. Signed funding, mark/index price,
next funding time, aggregate trade IDs, optional normal/non-RPI quantity,
sampled liquidation order fields and source timestamps validated.
If supplied, st must identify USD-M, not COIN-M. No spot aggregation.
Liquidation stream is sampled: at most one largest order per symbol per
1000ms; absence of a message is not proof of no liquidations.
No required liquidation count. A structurally complete run needs accepted
mark and trade frames, not book depth. Separate counters for mark and
liquidation; no full futures order book or REST open interest yet.
No cross-venue clock calibration, funding settlement history or live
validation. Same bounded archive and reconnect policy. No orders.
References: https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/ws-streams/market
