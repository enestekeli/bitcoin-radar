# Bitcoin Radar

Read-only Bitcoin and crypto market research terminal. No order execution, API credentials or guaranteed trade signals.

Python 3.10+ (standard library). Run `python -m unittest discover -s tests -v` and `python app.py`; open http://127.0.0.1:8766.

Initial scope: closed candle technical analysis, adaptive timeframe selection, REST depth, news headline classification, DEX candidate discovery and dark dashboard. All incomplete feeds are explicitly flagged. Risk scores are uncalibrated heuristics, not probabilities. Live providers require network validation.

Roadmap: synchronized WebSocket book, trade flow, futures metrics, verified news summaries, token security, paper trading and walk-forward validation.
