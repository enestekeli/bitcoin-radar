# Deribit BTC options REST pilot

Run: cargo run --release --manifest-path rust-market-live/Cargo.toml -- NEW.jsonl 120 deribit-options

BTC-settled options only (not USDC-settled options). Public get_instruments
catalog on start and every 300s, get_book_summary_by_currency every 30s after
response. Catalog validates strike, expiry, call/put, contract size and
settlement identity; chain requires known instrument names and preserves
mark IV, OI, volume, mark and nullable quotes in raw responses.
**OI is reported with an eight-hour delay according to provider docs.**
The run summary records oi_delay_seconds=28800, not inferred freshness.
Catalog may be cached; chain is a periodic snapshot, not real-time feed,
not guaranteed complete or atomic. New unknown instruments cause session
restart. No put/call ratio or Greeks computed; no live trade or ticker
subscription, Deribit futures or USDC options yet. No fake timestamps,
missing quotes or normalization. Bounded REST body (3MiB), timeout,
independent archive and structural audit. No keys or orders.
References:
https://docs.deribit.com/api-reference/market-data/public-get_instruments
https://docs.deribit.com/api-reference/market-data/public-get_book_summary_by_currency
