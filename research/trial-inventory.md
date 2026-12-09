# Q04 — historical trial inventory, partial

Audit cutoff: b5c0a184bf58c3ab120e8137fd6411d4e0f53ff5. GitHub commit listing returned 57 commits at audit time. Commit history records capabilities, not execution counts.

| Commit | Research capability introduced | Trial count / dates |
|---|---|---|
| 20c855d | Historical replay, EMA grid, walk-forward | Actual executions unknown; synthetic unit fixtures not market trials |
| 6b6354b | Matched historical timeframe comparison | Unknown |
| 10a2103 | Four policies and stop-distance sizing | Unknown |
| a208936 | Abstaining walk-forward and matched benchmarks | Unknown |
| 2592f46 | Trailing versus fixed stop comparison | Unknown |
| 4842759 | Shared cost geometry and entry filter | Unknown |
| 5d74c55 | Frozen baseline protocol | Initial archive failures; no complete trials verified from these failures |
| 23c3f43 | Completed frozen development baseline | 16 recorded market trials, 2021-12-01 to 2024-12-01 exclusive |
| b5c0a18 | Offline audit and preserved result | No new market trials |

The earliest confirmed complete fixed-grid market experiment is [run 48188764533](https://github.com/enestekeli/bitcoin-radar/actions/runs/48188764533). The earlier endpoints and UI allow user-specified or rolling windows; the actual local invocations, parameters, results, and dates are not reconstructed by source history or green CI. The prior trial count is therefore **unknown**, not zero. At least 16 completed trials are directly evidenced. A synthetic unit test does not count as an empirical market trial.

Reserved windows: 2024-12-01 to 2025-12-01 validation; 2025-12-01 to 2026-12-01 holdout (exclusive ends). Neither was accessed by baseline-v1. Earlier rolling-window experiments may overlap either; do not label either a pristine holdout. Do not report Deflated Sharpe using 16 as the lifetime trial count. A genuinely prospective evaluation must begin after a frozen protocol, with new observations.

Open evidence: local request logs, previous exported reports, manually inspected charts and strategy comparisons, and research outside GitHub. No new validation or holdout requests are authorized by this inventory.

Q04 status: repository inventory complete for this snapshot; lifetime trial accounting remains incomplete. Q05 is an explicitly separate, development-only sensitivity study, not independent confirmation.
