# P2.4 independent stablecoin reference pilot

Collect separate REST observations from Kraken and Bitstamp, both USDT/USD
and USDC/USD (market availability depends on provider and region):
    cargo run --release --manifest-path rust-market-live/Cargo.toml -- --fx-capture NEW-fx.jsonl 12

Four concurrent requests per round, five seconds between completed rounds,
1–360 rounds. Raw successful responses and transport errors preserved.
No redirects, four-second timeout, bounded body/record count. Independent
source identity, local receipt times, monotonic request duration. Each pair
requires two eligible quotes: positive and uncrossed, spread <=20bps,
request RTT <=1500ms, receipt separation <=2s, midpoint disagreement
<=10bps. These are pilot diagnostic policy, not venue accuracy guarantees.
A common depeg is preserved; never substitute one dollar. Failed round
invalidates subsequent lookup until a successful round is available.

    cargo run --release --manifest-path rust-market-live/Cargo.toml -- --fx-quote FX.jsonl USDT RECEIPT_EPOCH_MS 100

Reads a complete archive, validates lifecycle and terminal counts, selects
latest completed round at or before specified receipt timestamp; each
source receipt must be no more than 15s old. No future backfill or fallback
after error. Exact rational mean midpoint and amount conversion; at most
eight decimal digits on input. Not an execution price, exchange clock
calibration or quote freshness guarantee (REST may be cached). Local wall
time across separate runs must be independently checked before linking.
No live cross-venue engine integration, no automated currency conversion
of trading records, no full order book or on-chain redemption inference.
No API credentials, orders or real network requests in CI.
References:
https://support.kraken.com/articles/360000920306-api-symbols-and-tickers
https://www.bitstamp.net/api/
