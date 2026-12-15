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
