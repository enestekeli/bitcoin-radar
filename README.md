# Bitcoin Radar

Read-only BTC research and public-market data collection. No exchange API
keys, real order execution, validated profitability or production readiness.

## Quick start — Python application

Python 3.12 recommended.

    python -m pip install -r requirements.txt
    python -m unittest discover -s tests -v
    python app.py

Open http://127.0.0.1:8766. On Windows use setup.ps1 and start.ps1
in the repository directory. The paper account is simulation only.
The existing research protocols and defaults are unchanged.

## Native market-data pilot

Separate opt-in Rust collector. See [native collector guide](rust-market-live/README.md).
Use Rust 1.100.1 and the committed lockfile.

    cargo +1.100.1 build --locked --release --manifest-path rust-market-live/Cargo.toml

The live collector supports ten public market feeds, bounded raw capture,
normalization, offline reconciliation, rotation and quality diagnostics.
No automatic trading; the Python application does not yet consume the
Rust collector as its production data source.

## Research and validation

- [Historical feature documentation and experiment notes](README_HISTORY.md)
  (preserved original README; historical statements may be superseded).
- [Python package architecture](PACKAGE_ARCHITECTURE.md)
- [Research warehouse (DuckDB/Polars)](research/warehouse.md)
- [Rust core](rust-market-core/README.md)
- [Raw archive](rust-market-live/ARCHIVE.md)
- [Trade reconciliation](rust-market-live/RECONCILIATION.md)
- [Book parity](rust-market-live/BOOK_PARITY.md)
- [Host clock monitoring](rust-market-live/HOST_CLOCK.md)
- [Loss regimes and equivalence](rust-market-live/LOSS_REGIMES.md)
- [Normalization lineage](rust-market-live/PROVENANCE.md)
- [CI policy](rust-market-live/CI_POLICY.md)
- [Technical debt](rust-market-live/TECH_DEBT.md)

The frozen experiment protocols remain in their original files.
Offline tests and synthetic throughput results do not establish live
exchange coverage, execution quality or predictive edge.
