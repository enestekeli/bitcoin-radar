# P0.16 — staged Python package migration

Stage A moves 17 existing implementation modules into the
`bitcoin_radar` namespace. No algorithms, constants, protocols, or
execution behavior are intentionally changed; only internal imports
are updated. Root modules are compatibility aliases using sys.modules,
not duplicated implementations. Old and new names refer to the same
module object (shared mutable state, patches, caches, class identities).
Canonical class __module__ names change; old pickle paths resolve via
the alias in a checkout or the primitives wheel. New pickles require
the migrated package. Do not load untrusted pickles.

Dependency rule: analysis uses stdlib/analysis; data may use analysis
for deterministic trade features; strategy may use analysis; execution
may use data; risk, simulation and research are independent stdlib
primitives. No import from the package into legacy app/CLI modules.
A static AST check enforces this initial graph.

The installable distribution is **bitcoin-radar-primitives**, not the
full application. It includes migrated modules and their root aliases,
zero runtime dependencies. Build with `python -m pip wheel --no-deps
--wheel-dir dist .`. CI installs the wheel in a fresh venv outside the
checkout. The remainder of the application still runs from the repo.
Frozen JSON protocols and paths remain unchanged. App orchestration,
research lab, stores, provider clients, UI and simulator ledger remain
outside this stage. Rust core parity and receipt-clock workflows also
track canonical module paths. Heavy Rust stress does not run on
Python-only changes.

## Canonical locations

- `data_cache` → `bitcoin_radar.data.cache`
- `orderbook` → `bitcoin_radar.data.orderbook`
- `tradeflow` → `bitcoin_radar.data.tradeflow`
- `derivatives` → `bitcoin_radar.data.derivatives`
- `structure` → `bitcoin_radar.analysis.structure`
- `volume_profile` → `bitcoin_radar.analysis.volume_profile`
- `flow_context` → `bitcoin_radar.analysis.flow_context`
- `engine` → `bitcoin_radar.orchestration.engine`
- `micro_regime` → `bitcoin_radar.analysis.micro_regime`
- `walls` → `bitcoin_radar.analysis.walls`
- `strategies` → `bitcoin_radar.strategy.policies`
- `market_risk` → `bitcoin_radar.risk.market`
- `trade_costs` → `bitcoin_radar.execution.costs`
- `depth_execution` → `bitcoin_radar.execution.depth`
- `paper_limits` → `bitcoin_radar.simulation.limits`
- `scenarios` → `bitcoin_radar.research.scenarios`
- `evaluation` → `bitcoin_radar.research.evaluation`

## Stage B — providers, storage, simulation, infrastructure

Adds 11 implementation modules, totaling 28 across 11 layers.
The same alias compatibility applies. SQLite schemas and constructor
paths are untouched. Public provider adapters still receive their
transport from callers. The simulation ledger and deterministic
backtest move together with the existing policies and cost models.
Fusion joins orchestration. Static dependency checks now include the
new layers: storage may use orchestration, research, execution and
infrastructure; simulation may use orchestration, strategy and
execution. Providers and infrastructure are stdlib-only at this stage.

The primitives wheel is now 0.2.0. It still excludes the application
entry point, network orchestration and path-sensitive experiment CLIs.
No frozen protocol, strategy formula, exchange endpoint or database
schema was intentionally changed. Legacy modules remain as aliases,
including class pickle resolution. Existing full regression tests and
wheel smoke checks cover both import paths.

- `venues` → `bitcoin_radar.providers.venues`
- `oi_history` → `bitcoin_radar.providers.oi_history`
- `system_log` → `bitcoin_radar.infra.system_log`
- `runtime_metrics` → `bitcoin_radar.infra.runtime_metrics`
- `analysis_history` → `bitcoin_radar.storage.analysis_history`
- `opportunities` → `bitcoin_radar.storage.opportunities`
- `depth_history` → `bitcoin_radar.storage.depth_history`
- `micro_checkpoint` → `bitcoin_radar.storage.micro_checkpoint`
- `paper` → `bitcoin_radar.simulation.ledger`
- `backtest` → `bitcoin_radar.simulation.backtest`
- `fusion` → `bitcoin_radar.orchestration.fusion`

## Stage C — native Python market ingestion and microstructure research

Adds 16 modules; total 44 implementation modules in 11 layers.
Moves raw SQLite archive, archive library, pattern detection, refill,
replay, markout, maker study, uncertainty, shadow and forward review.
Moves public live/liquidation providers, historical loader and market
orchestration. Old module aliases retain identity; five legacy CLI
modules keep their main() dispatch when executed directly or via -m.
The optional live extra declares websocket-client; offline wheel imports
and CLI help still need no third-party runtime dependency. The existing
application requirements are unchanged. CI checks dependency permissions
(including lazy imports), legacy CLI invocation and wheel imports from
outside the checkout. Layer permissions are explicit, not a claim that
all layer-to-layer dependencies form a DAG; storage and research have
dependencies in both directions on different modules.

The primitives wheel version is 0.3.0. No strategy constants, archive
schema, endpoints, experiment protocol or paths are intentionally
changed. App/UI, remaining context collectors, and path-sensitive
experiment launchers stay outside this migration. No live provider
connection is performed by the new package smoke tests.

- `micro_patterns` → `bitcoin_radar.analysis.micro_patterns`
- `microstructure` → `bitcoin_radar.analysis.microstructure`
- `micro_refill` → `bitcoin_radar.data.micro_refill`
- `micro_uncertainty` → `bitcoin_radar.research.micro_uncertainty`
- `micro_library` → `bitcoin_radar.storage.micro_library`
- `micro_archive` → `bitcoin_radar.storage.micro_archive`
- `micro_markout` → `bitcoin_radar.research.micro_markout`
- `micro_maker` → `bitcoin_radar.research.micro_maker`
- `micro_replay` → `bitcoin_radar.research.micro_replay`
- `micro_shadow` → `bitcoin_radar.research.micro_shadow`
- `micro_forward` → `bitcoin_radar.research.micro_forward`
- `micro_review` → `bitcoin_radar.research.micro_review`
- `live` → `bitcoin_radar.providers.live`
- `liquidations` → `bitcoin_radar.providers.liquidations`
- `sources` → `bitcoin_radar.orchestration.sources`
- `historical` → `bitcoin_radar.orchestration.historical`
