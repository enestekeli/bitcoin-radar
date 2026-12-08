# Bitcoin Radar v0.8
Read-only BTCUSDT spot research prototype. Python 3.10+, websocket-client dependency for live public market data. No API keys or orders.

Run:
- python -m pip install -r requirements.txt
- python -m unittest discover -s tests -v
- python app.py
- Open http://127.0.0.1:8766

Auto mode ranks 1m–1h candidates using trend, relative volume, ATR and higher-timeframe agreement; 4h and 1d provide context. Scalp/day/swing modes constrain candidates. Selection score is a heuristic, not expected returns. Closed candles only; gaps and stale candles rejected. EMA, RSI, ATR, MACD, Bollinger bands, rolling VWAP, quote-volume delta, pivots, REST order book, RSS headline classification, DEX profile screening. The quote-volume delta is aggregated from candles, not a real-time trade-level CVD. DEX profiles are not verified memecoins or new launches. Book imbalance requires both sides to cover the same 20 bps band. Stale snapshots and missing inputs invalidate definitive risk classification.

Roadmap: synchronized WebSocket depth/trades, futures OI and funding, multi-exchange feeds, verified news and event calendar, contract security and holder metrics, historical replay and paper trading including costs, calibration and audit. No automatic orders.

Live provider connectivity is not verified. Risk and timeframe heuristics are uncalibrated. RSS summaries are headline rules, not article verification. Research only.

Sources: https://github.com/binance/binance-spot-api-docs ; https://docs.dexscreener.com/api/reference ; https://www.federalreserve.gov/feeds/press_all.xml ; https://cointelegraph.com/rss

Live v0.3: combined public spot depth/aggregate trade stream, buffered snapshot bootstrap, sequence checks, reconnect, periodic resnapshot, stale-data invalidation, rolling 15/60/300-second quote delta with warm-up flags, and public futures OI/funding/basis snapshots. Dashboard polls cached live state every two seconds. REST remains a labeled fallback; absent live depth or incomplete 60-second trade flow marks market risk incomplete. Live flow and futures are contextual data, not calibrated risk factors. No live connectivity test yet. Binance docs: https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md

Trade-level volume profile uses quote notional in 10 USDT price buckets, contiguous 70% value area, POC/VAH/VAL and warm-up status. Risk engine adds transparent heuristic flags for contradictory complete trade-flow windows, unusually high funding and mark/index divergence. No claim of calibrated predictive accuracy.

Market structure: delayed confirmed pivots, close-based BOS/CHoCH, wick-only sweep candidates, three-candle FVG, last-opposite-candle order block candidates, equal-level liquidity candidates, pivot trendlines and market regime. These are heuristics, not evidence of institutional orders. Chart displays recent structure events and active zones; pivot confirmation uses only already closed candles. Tests cover prefix invariance.

Visible liquidity walls: sampled synchronized book, complete 10 USDT buckets within +/-20 bps, threshold max(100k USDT, 4x median of other nonempty same-side buckets). Rapid reductions are transient observations, not verified cancellations or spoofing. Scenario geometry compares nearest support and resistance with ATR buffer and explicit hypothetical round-trip cost; not a signal or recommendation. No live execution.

News v0.5: six public RSS feeds (Fed, BLS CPI/PPI/employment, SEC, Cointelegraph), 60-second server polling while app runs, 90-day SQLite retention, first-seen timestamp, exact-title grouping, source health and horizon filters. Excerpts are feed text, not AI summaries. No event time invented. BLS iCalendar releases show timezone-aware local times and a heuristic near-release risk flag. Official feed URLs are documented but network access, calendar compatibility and coverage must be validated; no ETF flow provider or FOMC calendar yet. BLS https://www.bls.gov/feed/ and https://www.bls.gov/help/hlpiCAL.htm ; SEC https://www.sec.gov/newsroom/press-releases

Memecoin research v0.6: GeckoTerminal new-pool first page across Solana, Base, Ethereum and BNB, exact chain/address grouping, separate activity priority and observed security risk, GoPlus EVM/Solana checks with unknown fields and coverage, bounded 12-token security budget, 120-second scan cache and 30-day SQLite pool observations. Pool age is not token age. No verified memecoin classification, organic growth, centralized listing prediction, lock expiry or sale simulation. Risk score is not a probability or proof of safety. Network/provider access remains unverified. Docs: https://api.geckoterminal.com/docs/index.html ; https://docs.gopluslabs.io/reference/response-details ; https://docs.gopluslabs.io/reference/response-detail-1

The running application scans new pools every five minutes, publishes cached status and displays up to 200 historical pool observations through a read-only endpoint. Automatic collection stops when the app stops; scan requests are serialized and cached. The optional UI filter hides candidates without a complete zero-flag security check, which is NOT proof of safety. The filter does not validate memecoin classification or LP locks.

Backtest v0.7: paginated closed BTCUSDT historical candles, strict coverage, EMA long/flat reference strategy, next-open entries, ATR stop/target, stop-first ambiguous OHLC handling, gap assumptions, fee/slippage per side, mark-to-liquidation equity, drawdown, win rate, profit factor, daily Sharpe/Sortino (minimum ten daily returns), and buy-and-hold benchmark. Walk-forward selects from three fixed EMA configs on earlier training data, then tests non-overlapping later windows with chained capital. UI supports 7–30 days and 5m–4h. Reference only; does not validate full news, depth, derivatives, adaptive timeframe or risk engine. No live order execution or live paper ledger. Live historical endpoint unverified.

Period comparison uses identical UTC 4h-aligned start/end bounds across 5m, 15m, 30m, 1h and 4h, with independent 200-bar warmups and identical fixed configuration. Partial provider failures are visible. No automatic ranking or claim of future performance. Longer walk-forward windows may be needed for slower intervals; zero complete folds yields no metrics.

Local manual paper trading: persistent virtual 10,000 USDT account, read-only live book pricing, 10 bps per-side fee and 5 bps slippage assumption, stale/insufficient best-level liquidity rejection, no short or leverage, idempotent simulated fills, and realized/unrealized PnL. No API key or execution API. Virtual account actions require local-origin JSON POST. This is not an automated paper strategy or a matching engine; fill assumptions are simplified.

Fusion v0.8: deterministic evidence IDs, source-specific freshness checks, higher-timeframe, structure, order book and executed flow comparison, neutral news/funding context, caution/insufficient-data gates, selected timeframe rationale and Turkish report. The evidence is correlated; no probability, validated prediction or causal claim. No automatic orders. Existing risk remains authoritative; fusion is stricter about missing inputs.
