# Q05 — Development cost stress, complete

[Run 48192799673](https://github.com/enestekeli/bitcoin-radar/actions/runs/48192799673), commit cded8da83dc40ea3a93edd619a8e6e0a50b9ed6f.
Artifact 16230459626, SHA-256 598ffd919302510f3c163de0d63987168f0b65e8190c48c4280592d89ba962b5.
Protocol SHA-256 f898214d8dbe6a36456958a74074015b6b17239bb9d150a2b6de040e457cc103.
All 24 trials completed. Reference results reproduced exactly. Development data only; neither reserved period requested.

| Strategy (4h) | Filter | Reference net % | Moderate net % | Severe net % |
|---|---:|---:|---:|---:|
| Trend | 0 | 4.5425 | 0.6180 | -2.9842 |
| Trend | 4 | 4.5425 | 0.7868 | -2.8316 |
| Mean reversion | 0 | -9.3843 | -12.2225 | -14.7903 |
| Mean reversion | 4 | -9.3843 | -12.2225 | -14.2036 |
| Breakout | 0 | 5.0497 | 2.5906 | -0.7061 |
| Breakout | 4 | 5.0497 | 2.7314 | -0.7336 |
| Adaptive | 0 | 3.8683 | 0.8797 | -3.0103 |
| Adaptive | 4 | 3.8683 | 0.8797 | -3.7662 |

Costs per side (fee/slippage bps): 10/5, 15/10, 20/15. Static 10% BTC benchmark: +6.8777%, +6.8439%, +6.8103% respectively (not risk or exposure matched). Every row underperformed its corresponding static benchmark; all severe rows negative. Filter does not guarantee improvement. No evidence of a robust net edge; no parameters changed.

## Research decision after observing these results

No strategy promoted. Preserve both reserved historical windows rather than spend them on the current fragile candidates. This is a conservative decision **after** observing development results, not a preregistered hypothesis rejection. Q06 remains deferred. Q07 formal statistical inference remains blocked by unknown historical trial count and lack of untouched prospective outcomes. Q08 can collect descriptive prospective shadow observations under a separate frozen protocol; this does not validate or emulate the fixed 4h strategies. No new historical grid, no real orders, no automatic changes to paper execution.

Known market runs: 16 baseline + 24 stress executions = 40 recorded completed runs of configurations, including 8 repeated reference configurations (32 distinct settings across these two grids). These are correlated, not independent hypotheses. Prior lifetime trial count remains unknown.
