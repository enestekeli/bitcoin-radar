# Micro research controls and quality v1

Use after recording has stopped:
  .venv\Scripts\python.exe micro_markout.py micro_data\capture-....sqlite3 --controls --output micro-controls.json

The original candidate episode selection and costs are unchanged. Controls: first evaluated absence of that specific pattern per fixed 20-second monotonic slot; unknown is not absence, other pattern types may occur. Slots persist across session resets in one capture. Same direction, horizon, latency, spread, fees, slippage, quantity and missing outcome policy as candidate observations. No future exclusion, no optimized thresholds. Control and candidate outcomes can overlap.

Compare mean resolved net/gross markouts within identical five-minute local monotonic blocks that contain both cohorts. Report equal-weight block mean/median differences and numbers of resolved observations inside matched blocks. Null if no common blocks. This is a time-local descriptive comparator, not matched on all market conditions, a causal estimate, p-value, confidence interval or evidence of edge. Missing outcomes remain visible for each cohort; conditioning on resolved outcomes may bias results. No strategy promotion.

Quality adds wall-clock backsteps, all-event arrival gaps above one second, largest gap, usable depth updates, reset reasons and per-group resolution fraction. Reconnects and session boundaries contribute to arrival gaps; neither gaps nor clean closing measure missing exchange events. A study now rejects closed files lacking complete session boundaries. Raw offline replay can still inspect those files. Existing frozen 4h protocol unchanged.

Synthetic unit tests are software checks only. Real local archives and future independent evaluation are still required.
