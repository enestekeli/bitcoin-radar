# P0.4 clock probe

    radar-market-live --clock-probe NEW-clock.json 5

Six public REST clock endpoints in parallel per round (3–30 rounds).
Records request start/end local wall and monotonic time, RTT, raw JSON,
HTTP status, Age header and conservative server-minus-host intervals.
Rejects slow (>2s), detected local clock jumps (>20ms), nonzero Age,
invalid response and offsets outside 60s. Reports intersection only
when at least three valid observations and latest probe succeeded;
inconsistent samples do not produce an eligible offset. Kraken second
resolution is coarse-only. A global clock jump invalidates run-level
eligibility even if individual source summaries appear consistent.
No automatic correction, network one-way latency, or assumption that
REST time equals WebSocket matching engine time. Cache detection is
not proof of no cache. Coinbase and Hyperliquid explicitly unsupported
in this revision. No integration into live freshness gates yet.
No real API tests; synthetic parser and interval tests. Public read-only.

Provider documentation:
- https://developers.binance.com/en/docs/products/spot/rest-api
- https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Check-Server-Time
- https://www.okx.com/docs-v5/en/
- https://bybit-exchange.github.io/docs/v5/market/time
- https://docs.kraken.com/api-reference/market-data/get-server-time
- https://docs.deribit.com/api-reference/supporting/public-get_time
