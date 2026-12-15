# Binance USD-M depth and OI extension

Existing binance-futures mode now connects /public differential depth@100ms
and /market streams in one Tokio session. Depth events are validated for
instrument, time, exact decimals, duplicate price levels and pu->u linkage.
Zero size is a valid deletion. No REST snapshot bridge or reconstructed book
yet; no executable quote, completeness or full-book claim. Standard depth
excludes RPI. Source observation order is local, not global exchange order.
A fault on either socket restarts both (future improvement: independent
recovery); ping flushing is bounded but may briefly delay the other stream.

Public GET /fapi/v1/openInterest?symbol=BTCUSDT is polled asynchronously
immediately and 10s after each success. Failures slow to 60s and are logged
without resetting WS, unless archive or clock fails. 5s request and 16KiB
body limits. No zero substitution. Raw successful response bodies preserved
even if invalid; HTTP failure bodies not retained. Equal exchange timestamps
may be repeated observations, not independent updates. Time check is a
coarse sanity gate, not clock calibration. Counts are samples, not signals.

V2 audit supports both older mark/trade-only captures and the extended
summary with depth/OI/error counts. Success requires depth, mark, trade;
OI can be absent but failures are counted. Structural audit cannot prove
accepted-event parity or coverage. Same duration/archive limits and no
live test in CI. No Python runtime changes, no trading.

References:
https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/ws-streams/public
https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data
