# P2.1 — single-capture research warehouse

Install optional pinned research dependencies (Python 3.12 recommended):

    python -m pip install -r requirements-research.txt
    python scripts/market_dataset.py build raw.jsonl normalized.jsonl NEW_DATASET
    python scripts/market_dataset.py inspect NEW_DATASET

Requires complete Rust revision-2 normalization lineage, no mapping
rejections. The existing independent verifier validates the raw and
normalized bytes and envelope correspondence. Optional
--expect-implementation checks the claimed normalizer fingerprint.
Inputs are rehashed during/after loading. No enriched sidecars yet.

One output directory per capture. DuckDB observations contains every
normalized envelope, exact line bytes (excluding terminal), receipt
timestamps, source sequence and kind. trades contains one row per
trade-batch member with envelope/row position, original decimal strings,
IDs as strings, units, nullable exchange time and explicit side role.
DECIMAL(38,18) columns are populated only if exactly representable;
otherwise null and counted. No float conversion of trade price/quantity,
FX, inferred taker direction, aggregation or deduplication. All other
payloads remain available in observations, not separately projected yet.
Parquet is a ZSTD projection of trades, with Polars lazy grouped counts.
Zero trades is a valid observation dataset, not evidence of market coverage.

New directory only; manifest last, after closing database and checking
Parquet counts. Missing manifest means incomplete; do not use. Inspect
checks file digests and counts, not authenticity or independent payload
reconstruction. No cross-capture timestamp alignment, accepted book
replay, strategy validation, or promotion. Input caps follow lineage
verifier; 10M trade rows maximum, bounded inserts and DuckDB configured
512MB memory/2 threads (not a whole-process memory guarantee). DuckDB
executemany is a correctness-first baseline, not a throughput claim.
Real capture benchmark, additional projections and dataset registry
integration remain open. Tests use synthetic lineage fixtures and
Linux/Windows actual DuckDB/Polars installation.

## P2.2 — observation projections (schema 2)

Five additional DuckDB tables and corresponding ZSTD Parquet files:
book_frames, book_levels, quotes, derivative_metrics, liquidations.
Book headers retain zero-level frames and distinguish snapshots from
deltas. Delta deletion quantities remain zero; no accepted-book replay.
Each level retains side, position, units and frame identity. Sequence
and order-count JSON are convenience projections; exact source bytes
are retained in observations. Metric columns separate mark/index/oracle,
signed funding fractions, optional timing, OI unit and provider BTC/USD
OI fields. Absent values remain NULL. Sampled liquidation order and
position-side channels stay distinct; no trade-price substitution.
Exact text + nullable DECIMAL(38,18) across all monetary fields.
Polars summaries count nonrepresentable nonnull values independently
from missing values. Per-table caps 10M rows, no throughput guarantee.
Schema-1 inspect compatibility remains; no in-place upgrade.
Options remain in observations. No reconstructed books, cross-venue
joins, feature computation, actual coverage or market execution claim.

## P2.3 — verified multi-capture catalog

    python scripts/market_catalog.py build catalog.json DATASET_A DATASET_B
    python scripts/market_catalog.py inspect catalog.json
    python scripts/market_catalog.py export catalog.json trades NEW_EXPORT --venue binance --market spot

Catalog references 1..128 schema-2 datasets by resolved absolute local
paths (not portable if moved). Full existing dataset inspection at
catalog creation and before/after export; manifest byte digest and
raw/normalized lineage hashes pinned. Duplicate raw or normalized
capture hashes rejected even across copied directories. No claim of
deduplication across different overlapping captures. Six fixed
projection tables can be exported as ZSTD Parquet with capture ID
(normalized hash), raw hash, venue, market and symbol prepended.
Optional exact source filters; no arbitrary SQL from CLI. Strict
column schema equality, bounded row count (default/max 10M per export),
per-capture Polars row-count reconciliation including empty tables.
Ordering is capture ID, raw sequence and row/level index, NOT a
shared clock or chronological order. Monotonic times are local to
each capture. No FX conversion, cross-market aggregation, unit
normalization, join or accepted order-book replay.
New catalog file/export directory only; export manifest written last
with catalog hash, per-capture manifest digests and Parquet hash.
Full rehashing is deliberately conservative and can be slow. Assumes
trusted local files and stopped writers; before/after hashes do not
prevent concurrent malicious substitution. No actual live benchmark.

## P2.3a — stopped multi-source capture verification and sidecar recovery

    python scripts/capture_bundle.py diagnostics/run-.../capture NEW_VERIFICATION
    python scripts/capture_bundle.py diagnostics/run-.../capture NEW_RECOVERY --rebuild-with rust-market-live/target/release/radar-market-live.exe

Checks fixed mode identities, run/report aggregate counts, each complete
raw archive's structural audit and collector/telemetry counters, and
historical normalized lineage including reported prefix digest.
Optional --expect-implementation pins the normalizer fingerprint.
Missing, incomplete or inconsistent sidecars may be rebuilt from
complete audited raw into a new external directory using the supplied
trusted executable (600s per source). Never overwrite old bytes or
rewrite live success/failure. Incomplete raw is not synthesized or
normalized as complete. If the historical report lacks raw provenance,
the rebuilt raw digest is newly computed, not a historical hash check.
Manifest last; absent manifest means incomplete. Exit 0 means all
sources have structurally verified raw and zero-rejection normalized
observations with accepted samples; exit 2 means degraded/incomplete,
exit 1 invalid bundle/output error. Interruptions, stale streams,
duplicate exchange events, clock quality and independent market parity
are separate gates, not proven by this tool. Uses stopped, trusted local
files; not protection against concurrent malicious substitution.

## P2.4 — causal top-N Binance book export

    python scripts/market_book_replay.py RAW NORMALIZED NEW_BOOK_DIR --top 20

Independent structural audit and revision-2 lineage verification (no mapping
rejections), then replay raw depth using the existing spot and USD-M parity
state machines. Snapshot alone is not ready; a valid bridge must be applied.
All buffered updates become observable at snapshot receipt, with at most one
state emitted at that boundary. The original last applied depth receipt is
retained separately; old deltas do not refresh it. Export state per book
observation and session boundary, with no levels in warming_up, invalid,
stale, uncovered or closed states. A 2s monotonic freshness limit and original
snapshot price band gate the requested top-N; no unknown-tail zero fill.
A gap invalidates the current session, never silently resumes. Top 1..100
exact fixed8 integer prices/quantities, new directory, 1M rows/2GiB limit,
manifest last with input/output SHA256, depth count comparison, interruption
and replay failure counters. Exit 0 means replay checks passed, 2 means
inconclusive/degraded, 1 means invalid input/output. Does not verify accepted
trade events or full collector validation, compare independent REST parity,
or certify feature eligibility. Receipt boundary is only the lower bound
on availability, not measured processing completion. Consumers must apply
delay, check age at query time and never forward-fill across closed/invalid
states; shared-clock joins across captures remain prohibited. Spot and USD-M
only. JSONL correctness baseline, no throughput claim; Parquet integration,
cross-source gating and microstructure features are separate work.

## P2.5a / P3.1a — development book quality gate and L1 features

    python scripts/market_book_features.py RAW NORMALIZED BOOK_DIR NEW_FEATURE_DIR

Recheck raw structural audit, normalized lineage and book manifest/file
digests; align every exported book row to its raw receipt and require all
depth/snapshot/session boundaries. Block all feature values for interrupted
captures, malformed raw, wall backsteps, mapping/replay failures, or depth
counter disagreement. Non-ready book rows remain null and reset all state.
Development-only; no assertion of independent exchange parity, calibrated
time, holdout eligibility, trading readiness or positive strategy edge.
Microprice = (ask * bid size + bid * ask size) / total size; L1 imbalance
= (bid size - ask size) / total size. Exact integer/rational strings.
Best-level OFI uses price-conditioned changes of displayed quantities,
in fixed8 BTC units; 1s and 5s receipt-availability windows are open on
the left, closed on the right, and null until a continuous baseline spans
the full horizon. First ready book is a baseline, not an event. Duplicate
applied update does not create flow or refresh receipt. Reset on non-ready,
session/anchor change or more than 2s since preceding applied receipt.
No forward fill, exchange-time alignment or execution simulation.
Max 100k changes per window; existing 1M rows/2GiB output limits.
Exit 0 permits development feature extraction only, 2 blocks it, 1 invalid
inputs/output. Missing manifest means incomplete. Hashes are integrity
checks for stopped trusted files, not authentication. Actual live feature
benchmark, independent parity and statistical evaluation remain open.

## P3.2a — signed notional trade-flow imbalance

    python scripts/market_trade_features.py RAW NORMALIZED NEW_TRADE_FEATURE_DIR

Binance BTCUSDT spot and USD-M only. Independently parse raw aggregate
trade identity, exact fixed8 price/quantity and buyer-is-maker direction;
compare with the normalized row, including units, times and optional
normal quantity. Total aggregate quantity is used, not normal quantity
as a substitute. Fixed16 USDT notional (price * quantity); exact integer
strings for buy, sell, gross and signed volume, and ratio numerator/
denominator for TFI = signed/gross. A zero gross has undefined TFI.
1s/5s/30s receipt windows (left open, right closed), full warmup, reset
on session change or stale trade gap >15s. Strict consecutive aggregate
IDs as a conservative development screen; a gap is candidate missing
data, not proven loss (especially futures); duplicate/regressed IDs
are blocked. Whole capture is blocked for interruptions, malformed
raw, backsteps, mapping disagreements, ID discontinuity or accepted
trade count mismatch. No imputation and no CVD accumulation.
Every raw receipt boundary has one output row, allowing exact raw_seq
joins with same-capture book features; no future selection, no trade
direction inference from book. No independent completeness/parity,
execution, or holdout claim. Input hash checks in both passes, new
output directory, manifest last, max 100k window events, 1M output rows,
2GiB output. Exit 0 means development extraction allowed, 2 blocked,
1 invalid input/output. Actual cross-feature dataset assembly and
statistical study remain separate.

## P3.3a — same-run spot/perpetual receipt-time lead-lag

    python scripts/market_lead_lag.py CAPTURE_DIRECTORY NEW_STUDY_DIRECTORY

Requires both Binance modes in the same stopped supervisor run, successful
historical live pipelines and pinned raw/normalization lineage, no session
interruptions, malformed payload, clock backstep or mapping rejection.
Checks every raw receipt against common wall/monotonic origin (250ms
tolerance, not external clock qualification). Rebuilds fresh L1 book
states, requires replay checks. Samples strictly before fixed 1s grid
boundaries, 500ms maximum age since actual applied depth receipt. Missing,
closed, uncovered or invalid states remain null. Adjacent joint-valid
samples within the same sessions yield simple mid returns, signed integer
scale 1e12 (truncate toward zero). Fixed lags -5/-2/-1/0/+1/+2/+5 seconds;
positive lag is spot at t paired with perpetual at t+lag. No pairing across
any missing joint return between endpoints. Pearson correlation with exact
integer moments, float final coefficient, minimum 60 pairs and nonzero
variance. Report all lags; no best-lag selection, p-values or significance
claim. No FX assumption (both USDT), but spot and perpetual are different
instruments; not yet cross-exchange support. No inference of causation or
execution advantage from receipt-time ordering. Grid and fresh replay
manifests/digests published in a new directory; exit 0 descriptive evidence,
2 insufficient, 1 blocked input/output. Actual real-data coverage,
exchange-time/clock uncertainty, dependent bootstrap inference,
multiple-testing control, independent parity and combined OFI/TFI
dataset remain open.

## P3.3b / P3.5a — cross-venue receipt grid and indicative basis

    python scripts/market_cross_study.py CAPTURE_DIRECTORY NEW_STUDY

Verified same supervisor run, historical complete raw/normalized hashes,
common clock bracket, clean source sessions. Exclude failed/missing feeds
with reasons. Three disjoint groups: USDT spot (Binance/OKX/Bybit), USDT
perpetual (same venues), USD spot (Coinbase/Kraken). Binance uses fresh
L1 replay; others visible BBO, not reconstructed full books. 1s grid,
strictly earlier receipts, maximum 500ms observation age; non-Binance
source quote timestamp sanity -100..2000ms (Coinbase time is last trade).
Seven fixed lag correlations per pair, no significance/best lag claim.
Same-venue spot/perp relative mid basis and mark/index premium separate.
Partial derivative fields have independent receipt ages (5s mark/index,
60s funding/schedule); missing fields never refresh prior observations.
Funding is observed fraction and optional future settlement timestamp,
never settled payment; no period inferred. No FX, rate annualization,
borrow/margin or execution assumptions. Hyperliquid/Deribit not compared.
Output manifests pin raw, normalized, grid and generated Binance replay.
Real coverage and independent exchange-time validation remain open.

## P3.4 — five-second absorption/resistance proxy

    python scripts/market_absorption.py RAW NORMALIZED NEW_ABSORPTION_DIR

Binance BTCUSDT spot/USD-M only. Require independent raw/normalized trade
validation and consecutive aggregate IDs, complete clean book replay.
Fixed nonoverlapping 5s windows starting 1s after run origin, trades in
[start,end), quotes strictly before each grid boundary, fresh at all six
1s points (500ms max age). No crossing non-ready state or session/anchor
change between grid ticks; >2s applied-depth gap breaks coverage.
Exact gross >=10k USDT, >=10 aggregate observations, |TFI| >=3/5, and
absolute mid move <=1bp define directional resistance proxy. Thresholds
fixed development choices, not calibrated. No hidden-order inference,
and never label before end boundary. Includes exact signed flow, endpoint
mid return and lineage; windows blocked for coverage retain diagnostic
flow but no price-based label. No future target or profit claim.

## P3.5b — fixed historical carry benchmark

    python -m bitcoin_radar.research.carry_research --data-root NEW_CARRY_DATA

Separate frozen November 2024 development study. Existing checksum-verified
hourly spot/perp/mark and settled funding archives, complete UTC coverage,
no holdout. Daily equal-BTC long spot/short perp at 01:00, close 23:00,
settlements at 08:00/16:00 (actual source timestamp retained). Short receives
positive rates and pays negative rates, scheduled hourly mark-open as payment
price proxy. Basis PnL, funding, fees (10bps/leg), slippage (5bps/leg) and
net before capital costs separately recorded. Four-leg turnover, contrast
with identical positions excluding funding. Exact rational math on existing
loaders' decimal representations (loaders already parse floats). No
directional strategy, borrowing/capital/margin/liquidation or executable
carry claim. Journal binds protocol, inputs and report; manual historical
workflow separates external data failures from deterministic tests.

## P3.5c — monthly carry and daily turnover contrast

    python -m bitcoin_radar.research.carry_monthly --both --data-root NEW_CARRY_DATA

Freeze a separate monthly protocol before viewing results; retain daily v1
as turnover-cost stress, not the primary carry benchmark. Same November
2024 archive across both journals, one equal-BTC position Nov 1 01:00
through Nov 30 23:00 UTC (718h, 89 settlements). Avoid entry/exit at
funding boundaries. Four monthly legs versus 120 daily legs. Matched
10bps fee and 5bps slippage per leg baseline; separate 10bps spot/5bps
perp fee sensitivity, 5bps slippage each (assumed, not account quotes).
Contrast total USDT per BTC, funding/no-funding, basis and turnover;
no compounding or return on committed capital. Monthly single-regime
development result is descriptive only. Historical workflow runs on
monthly protocol changes, separate from deterministic CI. No promotion
until multi-regime validation and capital/margin/risk/cost modeling.

## P2.3b — bounded rotation verification batches

    python scripts/rotation_verify.py diagnostics/background-capture/rotation diagnostics/verified-batch-001 --limit 8

Snapshot segment directory names; default excludes newest even if its
report exists, because it may still be active. A later directory is
evidence the normal single rotation writer advanced, not a lock against
manual edits. Use --stopped only after confirming the worker and Rust
child exited. Trusted local archive only. Read-only input, new external
output, up to 32 segments per invocation; run existing independent
capture_bundle checks for each report, enforcing the six-source rotation
plan. Record invalid, degraded and missing reports separately. Never
synthesize missing records or merge monotonic clocks. Batch manifest
published last; --after NEXT_AFTER with a new output processes subsequent
segments (cursor includes failed segments; retry failures deliberately).
Exit 0 all selected verified and nonempty, 2 empty or degraded, 1 invalid
batch. No automatic job scheduling or data deletion. Tests exercise
selection and isolation with mocked bundle verification; existing
capture_bundle tests exercise actual raw and normalized fixture checks.

## P3.6a — exact joint book/trade feature export

    python scripts/market_joint_features.py RAW NORMALIZED NEW_FEATURE_ROOT

For stopped Binance spot or USDT perpetual captures only. Run fresh
top-1 replay, book features and trade features, then merge sparse book
boundaries against the dense trade stream by exact raw sequence, session,
receipt monotonic and wall timestamp. Both independent quality gates
must pass; otherwise all joined features are null. No forward fill of
trade windows, no crossing captures, no future returns or execution
claims. Keep original fixed integer/rational features, separate window
warmup nulls and readiness counters. A joint_available row need not have
all windows warmed. Verify both feature streams' hashes, bounds and counts
including the unused dense tail before publishing joint/manifest.json.
Intermediate artifacts may remain after failure; only a final manifest
indicates completed join. Input feature artifacts are trusted local
exports, not cryptographically authenticated. Exit 0 nonempty joint
availability, 2 blocked/empty, 1 invalid. Multi-capture orchestration,
absorption join, fixed grid targets and statistical evaluation remain open.

## P3.6b — fixed grid and forward mid-return targets

    python scripts/market_forward_grid.py RAW NORMALIZED NEW_FEATURE_ROOT

Fresh single-capture Binance replay and joint features, sampled on fixed
1s receipt-time boundaries, strictly before each boundary. Latest exact
book/joint boundary must agree; applied-depth age <=500ms. Trade flow
is as of that book event (not recomputed at grid time); reject if last
trade is older than 15s at grid time. Keep warmup nulls. No interpolation.
Separate grid/grid.jsonl features and grid/targets.jsonl labels for
1/5/15/30/60s future mid-price returns, exact numerator/denominator.
Require every intervening grid tick covered, same session and replay
continuity generation (non-ready states or >2s applied-depth gap break
continuity); this does not prove uninterrupted exchange liquidity.
Missing tails or gaps are censored, never zero-filled. Both development
gates must pass; no targets otherwise. Pin source and file hashes and
publish manifest last. At most 3600 grid ticks per capture. No combining
segment clocks, executable prices, latency assumptions or strategy fit.
Multi-capture batch orchestration, absorption join, walk-forward
evaluation and cost models remain open.

## P3.6c — absorption integration and bounded rotation research

    python scripts/market_rotation_research.py diagnostics/background-capture/rotation diagnostics/research-batch-001 --limit 1

Explicit offline research command, no collector changes or scheduling.
Verify closed segments first (exclude newest); conservative all-six-source
verification gate, then Binance spot and perpetual only. Fresh replay,
joint features, grid and absorption; require raw/normalized digest
agreement and identical replay digest. Merge absorption at its exact
five-second window end boundary only; do not forward-fill or attach
blocked coverage flow. Verify separate targets but never put them in
feature rows. Absorption remains a displayed-price resistance proxy.
Sequential 1..4 segment batch; 16 GiB free-space admission before each
source, not a quota or guarantee against concurrent writes. Intermediates
are retained and may be large; no automatic deletion or compression.
Run manually when CPU/disk resources permit. Output manifest lists blocked
sources and digest-pinned successful outputs. Retry blocked entries
deliberately rather than assuming cursor means success. No clock merging,
execution, model fit, or real-data performance evidence.

## P3.7a — fixed descriptive signal study

    python scripts/market_signal_study.py diagnostics/signal-study-001.json diagnostics/research-batch-001

Eight fixed signed feature hypotheses, five horizons, spot and perpetual
reported separately. Imbalance, microprice deviation, 1/5s OFI, 1/5/30s
TFI and contrarian absorption proxy (zero for other valid windows, null
for absent windows). No signal fitting or optimized thresholds. Each
horizon samples fixed 1+k*h seconds within each capture; intervals do
not overlap within a horizon, but observations are not independent.
Record scheduled, missing features/targets, paired rows and active signed
observations. Strict hits exclude ties from numerator but not denominator.
Report signed future mid-return bps and matched always-long comparator;
Pearson only with >=60 pairs and positive numerical variance. Exact
feature ratios before float descriptive aggregation. Equal-capture means
and positive-capture counts, no p-values or ranking; different captures
can overlap in market time. Verify manifests and artifact hashes, reject
duplicate raw hashes, no cross-capture clocks. Max 16 batches/128 entries.
Trusted local derived artifacts, not authentication. Development only;
no trading readiness, independent holdout, costs, executable returns,
walk-forward fitting or regime qualification. Missing observations are
not zero-filled. Blocked batch entries listed, invalid ready inputs fail
the report. Report is create-only.

## P3.7b — chronological development walk-forward

    python scripts/market_walk_forward.py diagnostics/walk-forward-001.json diagnostics/research-batch-001 diagnostics/research-batch-002

Single rotation root; require explicit contiguous segment inventory and both
market entries, including blocked entries. Reject duplicate raw hashes and
same-market local wall overlap/backsteps, rehash original raw files. No
external clock calibration or exchange timestamp ordering claim. For each
market, train on six preceding segments, leave one whole segment as embargo,
test the next segment. Slide one segment at a time. Fixed eight signals and
five horizons; require four active training captures and 60 active observations,
select highest positive equal-capture signed gross mid bps, deterministic
tie order; abstain otherwise. Thresholds chosen for development, not
statistically calibrated. Freeze selection before using test metrics.
Blocked captures retained, never substituted by older successful captures.
Report all folds, active/no-active/blocked/abstention, equal-fold gross mid
return and matched always-long baseline, not portfolio PnL. Raw files and
derived artifact hashes checked; trusted local data. Retrospective development
only, overlapping training sets, no independence or untouched holdout claim,
fees, spread, slippage, latency and capital constraints not included.
Spot short direction is hypothetical, not executable spot shorting.
Exit 2 if no evaluated folds, 1 invalid input, 0 descriptive evidence.

## P3.8a — displayed L1 taker cost scenarios

    python scripts/market_execution_costs.py diagnostics/research-batch-001/segment-000000/binance diagnostics/cost-001.json

Recheck combined and grid manifests against original top-1 replay; rehash
feature and replay files and reconstruct quotes at the exact same grid
boundaries, including displayed quantity. Fixed 0.001 BTC hypothetical
size. Independent per-signal/horizon nonoverlapping entry lattice; spot
long only (negative signals skipped), perpetual both directions. Baseline
1s entry delay, spot/perp fees 10/5 bps per leg, 1bp adverse slippage per
leg; stress 2s, fees 15/8, 3bp slippage. Fixed assumptions, not actual
fees or measured latency. Exit horizon measured after delayed entry;
use displayed ask for buy, bid for sell, and screen size on both legs.
Require continuous fresh sampled quote coverage through entry and exit.
Count canceled entries and censored exits separately; completed-only
means are subject to censoring bias and not portfolio return. No actual
fill/queue guarantee, depth impact beyond L1, leverage, margin, funding,
capital costs, order placement or automatic strategy promotion.
Fees on both adjusted notionals, exact rational cost decomposition in
entry-mid bps, convert to float only for report. Separate gross mid,
spread, slippage, fee and net. Capture-local development only; cost-aware
walk-forward selection and portfolio/risk accounting remain separate.
