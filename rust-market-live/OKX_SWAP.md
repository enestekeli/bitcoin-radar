# OKX USDT perpetual raw pilot

Run: cargo run --release --manifest-path rust-market-live/Cargo.toml -- NEW.jsonl 120 okx-futures

Public BTC-USDT-SWAP books5, trades, mark-price, funding-rate and
open-interest; BTC-USDT index-tickers is intentionally a distinct index
instrument. Spot/perpetual archives remain separate. Contract sizes remain
contract sizes; not converted to BTC or notional. OI has distinct contracts,
coin and USD fields. Funding and OI use exact decimal text validation
(up to 128 characters) because provider precision can exceed eight decimal
places. No f64 rounding, normalization or funding settlement calculations.
Six subscription acknowledgments and idle ping/pong; raw frame counts.
Books5 is a snapshot, not full depth. Funding may arrive every 30–90s; no
assumption of missing data if absent in a short capture. Existing completion
gate requires mark, depth and trade only; funding/index/OI counts exposed.
Liquidation channel not subscribed yet (all SWAP instruments); no fabricated
liquidation count. No live connectivity, cross-venue comparison or complete
coverage claim. Archive remains V2, same bounds and read-only scope.

References: https://www.okx.com/docs-v5/en/
