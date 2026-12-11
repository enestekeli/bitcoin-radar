# M8/M9 fixed micro markout research v1

Run offline after a capture closes:
  .venv\Scripts\python.exe micro_markout.py micro_data\capture-....sqlite3 --output micro-results.json
Output must be a new JSON file. No network or execution, no mutation of the capture. Existing frozen 4h prospective protocol is unchanged.

Six pattern types (absorption, sweep/reclaim, refill, both sides) and fixed direction hypotheses. Sample on first accepted trade per local wall second using already arrived events. A candidate begins at a rising edge on evaluated samples; unknown does not reset the edge; 20s per-kind cooldown; resets at stream discontinuities. Candidate direction is a hypothesis, not an order. The down leg is a symmetric hypothetical short exposure, not executable spot trading.

Fixed 0.01 BTC quantity, 1/5/15s horizons measured from actual simulated entry. Three fixed scenarios: 100ms/5bps fee/1bp slippage, 250ms/10bps/2bps, 500ms/10bps/5bps, all fees and slippage PER LEG. These are stress assumptions, not observed Binance fee tiers or network latency. Entry and exit use first newly accepted non-bootstrap depth update on/after each target, within 1s and with sufficient visible top-level BTC. Buy ask/sell bid and reverse at exit; no crossing more levels. No reuse of future quote at signal, no fabricated fills. Observed depth gaps >1s, sequence errors, session ends, and insufficient top quantity invalidate pending markouts. Replay has no exchange queue or market impact. Failed/in-progress files rejected.

Report includes candidate/entry/resolved/missing counts, conditional gross midpoint markout, spread cost, assumed slippage and fee, net bps, positive fraction, realized modeled delays. Empty groups report null; overlapping horizons/scenarios are not independent trades. No portfolio returns, stop logic, baseline control, multiple-testing correction, real-data calibration or statistical evidence of edge. Require actual archive data and independent evaluation before any strategy use. Never connect to AutoPaper or real orders.
