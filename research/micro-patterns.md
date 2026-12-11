# Trade-only microstructure candidates v1

Fixed descriptive rules; not optimized, not a trading strategy. Separate from the frozen prospective protocol. Evaluate only previously accepted, contiguous aggregate trades with event time before the closed second; require retained history at the window start, at least 20 observations spanning at least six seconds per window, and a last print within two seconds. Live API also checks local receipt freshness. Reconnect, trade gap or ring overflow can remove coverage.

Absorption (10s): at least 50k USDT, at least 70% one-sided aggressive notional, at most 3 bps directional excursion, directional close between -2 and +1 bps. This is only a trade/price response pattern, not proven passive absorption.

Sweep/reclaim proxy (prior 10s versus recent 10s): at least 2 bps through prior observed extreme, >=5 outside prints and 10k USDT, >=65% matching aggressive side, close at least 1 bp back inside prior range. Not actual order-book depletion, stop trigger or liquidation identification. No future prints used.

Offline: python micro_replay.py <capture> --patterns. Sample at first accepted trade arrival per wall second, using same detector and resets; counts overlap, not unique events or evidence of returns. Live view is evaluated when requested, so sample counts need not match. No new execution or promotion rules. Real calibration and out-of-sample assessment remain unperformed.
