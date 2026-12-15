# P0.13 — loss versus volatility, preliminary equivalence diagnostics

Reconciliation now adds minute_metric_version=2, reference_return_count
and reference_realized_variation_bps: sqrt(sum of consecutive within-minute
aggregate-trade squared log returns))*10000. This is a trade-price
realized-variation proxy (bid/ask bounce, aggregation and no minute
boundary returns), not noise-free midprice realized volatility.
Historical v1 reports must be regenerated for this metric.

Prepare a protocol JSON before inspecting results. Example only, not a
frozen research rule:

    {"version":1,"market":"spot","start_day":"2026-12-16","end_day":"2027-02-13","low_max_bps":2,"high_min_bps":10,"margin_percentage_points":0.05,"block_days":3,"min_events_per_group_day":1000}

    python scripts/binance_loss_regimes.py --protocol protocol.json --reports day1.json day2.json --output loss-regimes.json

Supply every full UTC day in the declared interval. Fixed low/high
thresholds must come from prior calibration or economic rationale,
never the tested days. Separate spot and futures. Reports must pass
reference/input checks; daily ID and underlying-ID boundaries must
connect. Reject duplicate days, partial windows, inconsistent totals.
No fabricated zero-trade minutes or zero-volatility classifications for
single-trade minutes. Empty reference minutes and live-only IDs stay
visible; missing days, live-only rows, invalid boundaries and missing
high/low groups block inference. Provider revision management remains
manual. A protocol hash is reproducibility metadata, not proof of
preregistration. Keep protocol in a separate immutable commit before
collection.

Compare within-day high vs low aggregate missing-ID percentages and
missing-notional percentages. Weight days equally, events/notional
within a day. Report exact input count and notional totals in each
regime; field disagreements remain separate. Approximate moving-block
bootstrap 90% percentile CI for paired daily differences, 4999 fixed
seed draws. Strict interior of +/- margin for both count and notional,
both declared block length and doubled length, is required for joint
equivalence. At least 30 days and ten complete blocks for each length;
constant observations yield inconclusive, not an automatic pass.
Non-rejection is not equivalence. This is a bootstrap interval
analogue of TOST, NOT exact parametric TOST, a guaranteed power analysis,
or a research eligibility certificate. Block lengths and thresholds
require ex ante justification; longer dependence can invalidate CI.
No causal claim or proof of zero outages. Real data, calibrated power
and stricter subminute gap gates remain open.

Exit 0 joint sample-based equivalence, 2 inconclusive/outside margin,
1 invalid input. Output is create-only. No heavy Rust source changes.
