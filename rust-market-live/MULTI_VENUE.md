# OKX raw spot pilot

The existing binary accepts a final optional venue argument (default binance).
Run independent processes with distinct new output paths:

    cargo run --release --manifest-path rust-market-live/Cargo.toml -- binance.jsonl 60 binance
    cargo run --release --manifest-path rust-market-live/Cargo.toml -- okx.jsonl 60 okx

For simultaneous capture build once, then start the executable in two terminals.
Each process has its own bounded archive and monotonic origin; wall clocks
are not sufficient proof of cross-venue synchronization. No combined order
book, common CVD or cross-venue price metric yet.

OKX public BTC-USDT books5 (top-five snapshot on change) and trades
(aggregated frames), subscribe acknowledgments, idle ping/pong and reconnect.
Checks symbol, channel, bounded shape, positive exact decimals, order and
crossed books, timestamps and taker side. Archive records raw text including
control frames; counts refer to valid market frames, NOT unique underlying
trades or full depth. No continuity inference from OKX sequence/trade IDs,
no checksum or reconstruction of deeper books. Schema is a deliberately
strict pilot and may reject real provider variations. Live access untested.

V2 audit identifies venue via run metadata, counts OKX controls separately
and checks structural bounds only. It does not independently validate the
OKX market contents or prove lossless capture. Separate archive filenames
are mandatory. Same 512MiB/one-hour pilot limit; no changes to Python runtime.

References: https://www.okx.com/docs-v5/en/
https://my.okx.com/docs-v5/trick_en/
