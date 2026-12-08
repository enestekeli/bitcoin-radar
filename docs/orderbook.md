# Spot order book synchronization
Implemented a transport-independent state machine for replaying buffered Binance diff-depth events after a REST snapshot. Old events are ignored; a missing update, wrong symbol, invalid level or crossed book invalidates the state. Quantities replace previous values; zero deletes the level. Metrics are unavailable before the first bridging event or after staleness. The initial snapshot boundary limits which price bands can be considered covered.

Reference: https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md#how-to-manage-a-local-order-book-correctly

Not integrated into the running dashboard yet. Next: bounded arrival-order buffer, async WebSocket transport, REST snapshot bootstrap, retry/backoff, reconnect/reset, periodic re-snapshot, metrics publication and live integration tests. The current dashboard remains REST-only. Do not use these metrics as a trade execution feed.
