# V6 chronological forward fold v1

This is a two-command forward validation building block, not automatic multi-fold optimization. Repeat with predeclared expanding training windows and nonoverlapping test windows for a walk-forward series. Record all folds, including no-selection folds. Do not move boundaries after viewing outcomes.

Plan command takes only whole CLOSED training files and explicit UTC train start/end and test end. Test start = train end + 60s embargo. Intervals are half-open; files crossing a boundary are rejected rather than split. All supplied files must pass batch quality checks; duplicates/excluded files/overlap/backsteps prevent selection. A file's first and last wall times are checked before replay, internal clock backsteps by batch review. Gaps between captures are not filled. Coverage of the whole calendar window is not guaranteed.

Fixed primary scenario moderate (250ms, 10bps fee and 2bps slippage per leg), horizon 5s. Six hypotheses considered in development only. Require >=100 resolved candidate and control observations each, >=90% resolution each, >=20 matched blocks, positive candidate net mean and positive matched-block difference. Select largest matched-block mean difference, lexical tie break; no candidate if none pass. No other parameters optimized. These are engineering research filters, not a significance test.

Example:
  python micro_forward.py plan --train-start 2026-12-12T00:00:00Z --train-end 2026-12-19T00:00:00Z --test-end 2026-12-26T00:00:00Z --output fold1-plan.json TRAIN_FILES...
Save printed SHA-256 independently before accessing future test outcomes.
  python micro_forward.py evaluate --plan fold1-plan.json --plan-sha256 SAVED_SHA --output fold1-test.json TEST_FILES...
Evaluate checks plan fingerprint, frozen version/choice/windows and forbids training hashes. No selected hypothesis => no test replay. Reports only selected primary result, even when it fails. Underlying replay calculates all groups internally; this does not establish externally enforced blindness. Output files are create-only. No auto promotion, no statistical confirmation, no claim of independent samples or live profitability. User must ensure future files were not previously inspected and preserve plan digest/version; fingerprint is not an external timestamp or tamper-proof registry. Existing frozen 4h prospective protocol unchanged.
