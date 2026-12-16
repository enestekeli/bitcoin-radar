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
