# Development baseline v1 — frozen result

Source: [GitHub Actions run 48188764533](https://github.com/enestekeli/bitcoin-radar/actions/runs/48188764533), commit `23c3f438a4cba58c4f54a5cd6d9c73d45470c35b`.
Artifact ID 16230022131, SHA-256 `24c0a8095501ba80744bbbb9a44e1c5d23ee6783ce3eeab56368a601aa082c5a`.
Run ID `20491db507124d19bdc970da9c18bb78`; protocol SHA-256 `873053552970a9f4486d92aa1350e90b4dd8cfec307f155bc3b157137b774df7`.
Executed 2026-12-08 UTC. 27,767 observed hourly bars including warmup; one absent hour during the documented March 2023 interruption. All 16 planned trials completed. No synthetic fills for absent hour.

Development period: 2021-12-01 through 2024-12-01 exclusive. Fees 10 bps and slippage 5 bps per side; long/flat spot, max allocation 10%, risk fraction 0.5%. No historical spread/order book/news replay.

| Interval | Strategy | Filter 0 net % | Filter 4 net % | Filter 4 trades | Filter 4 max DD % | Filter 4 mean R | Filter 4 profit factor |
|---|---|---:|---:|---:|---:|---:|---:|
| 1h | Trend | -17.40 | -16.03 | 795 | 17.60 | -0.1251 | 0.7438 |
| 1h | Mean reversion | -21.53 | -21.03 | 600 | 21.31 | -0.2350 | 0.6050 |
| 1h | Breakout | -14.96 | -14.27 | 550 | 14.35 | -0.1345 | 0.6861 |
| 1h | Adaptive | -10.96 | -10.51 | 556 | 11.20 | -0.1066 | 0.7735 |
| 4h | Trend | 4.54 | 4.54 | 175 | 4.82 | 0.1002 | 1.1885 |
| 4h | Mean reversion | -9.38 | -9.38 | 161 | 10.35 | -0.1597 | 0.6599 |
| 4h | Breakout | 5.05 | 5.05 | 142 | 3.15 | 0.1372 | 1.2687 |
| 4h | Adaptive | 3.87 | 3.87 | 144 | 4.22 | 0.1020 | 1.1853 |

Full BTC buy-and-hold: +68.7766%; static 10% BTC / 90% cash: +6.8777% (not risk- or exposure-matched). Every strategy underperformed this static allocation benchmark in net return. The three positive 4h strategies all had negative 2022 calendar-year returns. The 4x filter rejected zero 4h entries and did not improve 4h results; it reduced but did not eliminate 1h losses. Six positive rows are three pairs, not six independent discoveries.

## Decision and limitations

No proven edge, no automatic real execution, no promotion based on this result. Keep 1h and mean reversion as recorded negative evidence, not parameter-tuning targets. Preserve all four 4h results including negative controls. Before reading any validation data, inventory previous experiments, freeze a separate evaluation protocol (candidate set, fixed fee stress, benchmarks, acceptance/rejection criteria), and distinguish previously inspected periods from genuinely untouched future observations. Baseline-v1 did not request the reserved validation or holdout windows, but earlier experiments may overlap them. Do not claim a pristine holdout or deflated Sharpe until provenance supports it. Prospective paper observations are separate from historical backtest evidence.

The full original artifact contains all unrounded metrics, source archive checksums, regime breakdowns, and trial ledger. Download it from the linked run while retained; verify offline with `python quant_review.py path/to/artifact.zip`. The audit checks artifact integrity, exact protocol and 16 paired outcomes, and ledger consistency without network access. It does not independently replicate the backtest.
