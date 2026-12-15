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

## Stage D — context providers and service orchestration

Adds 20 existing implementation modules: total 64 across 11 layers.
News, economic calendar, FOMC, ETF, macro context, token/holder
providers, watchlist services, notifications, risk monitoring, virtual
auto-paper service and historical research orchestration now use
canonical imports. The compatibility aliases preserve module identity
and shared locks; no new provider or service is enabled. Existing
configuration, endpoints, database paths, default risk thresholds,
paper-trading conditions and frozen research protocols are unchanged.

The primitives wheel version is 0.4.0. The optional context extra
declares tzdata for calendar operations on systems lacking an IANA
timezone database. Live extra remains optional. Offline smoke checks
do not perform network operations or install extras. The full app
continues using requirements.txt. Context features are not newly
validated against live providers by this migration.

Layer import permissions expand to cover existing dependencies.
They do not guarantee layer-level acyclicity. The app entry point
and protocol-sensitive experiment modules remain in the checkout;
their data paths and startup/shutdown lifecycle require a separate
migration. No claim that the whole application is installable yet.

- `news` → `bitcoin_radar.providers.news`
- `economic` → `bitcoin_radar.providers.economic`
- `fomc` → `bitcoin_radar.providers.fomc`
- `etf` → `bitcoin_radar.providers.etf`
- `macro_context` → `bitcoin_radar.providers.macro_context`
- `macro_surprise` → `bitcoin_radar.providers.macro_surprise`
- `holders` → `bitcoin_radar.providers.holders`
- `memes` → `bitcoin_radar.providers.memes`
- `chain_transfers` → `bitcoin_radar.providers.chain_transfers`
- `llm_explain` → `bitcoin_radar.providers.llm_explain`
- `launch_research` → `bitcoin_radar.providers.launch_research`
- `alerts` → `bitcoin_radar.infra.alerts`
- `watchlist` → `bitcoin_radar.storage.watchlist`
- `watch_scanner` → `bitcoin_radar.orchestration.watch_scanner`
- `watch_security` → `bitcoin_radar.orchestration.watch_security`
- `risk_monitor` → `bitcoin_radar.orchestration.risk_monitor`
- `auto_paper` → `bitcoin_radar.simulation.auto_paper`
- `research` → `bitcoin_radar.orchestration.research`
- `news_reaction` → `bitcoin_radar.orchestration.news_reaction`
- `gate_contrast` → `bitcoin_radar.research.gate_contrast`

## Stage E — HTTP application and prospective audit

Moves six existing modules; total 70 migrated implementations across
12 layers, plus a protocol resource loader. The local HTTP server
and its startup/shutdown sequence now live in application.server.
The legacy app.py launcher executes a fresh application namespace
with its own directory as data root, preserving the original executable
semantics. Importing app aliases the canonical module for existing
HTTP tests and monkey patches. The bind address, port, endpoint
handlers, JSON request guards and research-mode gate are unchanged.
A missing index.html blocks startup before any workers start.
The installed wheel is still not a standalone application launcher:
it does not bundle the UI or application data directory.

Prospective v1/v2 original JSON files remain in research/ with
unchanged bytes. The wheel includes byte-identical resource copies.
Checkout reads use the original files and fail closed when missing;
wheel reads use packaged resources. Tests compare bytes and hashes.
Neither observation windows nor signal, maturity, or promotion rules
are changed. Existing startup test still checks real resolver lifecycle
and prospective recording with unrelated external workers mocked.
Wheel version 0.5.0. Remaining path-sensitive experiment CLIs are
outside this stage. No live provider validation is implied.

## Stage F — quantitative research tools

Moves the remaining nine root implementation modules, totaling 79
migrated modules across 12 layers. All former top-level implementation
entry points are compatibility aliases or CLI dispatchers. Eight
original frozen JSON protocols remain unchanged at their checkout
paths, with byte-identical wheel resources. Tests compare both copies
and the protocol reader digests. Wheel version 0.6.0.

Existing research CLI defaults still use their checkout data folders.
Installed research CLIs that download or write development datasets
require an explicit --data-root. CLI help and missing-data-root
checks run offline. Diagnostic network probes remain explicit
commands. Existing development and provider-diagnostic CI triggers
are preserved and also track the moved canonical paths; those jobs
can perform their pre-existing public network requests. No new
strategies, trial grids, holdout access, endpoints or data policies.
The web application still requires a checkout containing index.html;
standalone UI distribution and a new experiment registry are separate
work, not implemented here. No live market qualification is implied.

- `quant_archive` → `bitcoin_radar.research.quant_archive`
- `quant_lab` → `bitcoin_radar.research.quant_lab`
- `quant_review` → `bitcoin_radar.research.quant_review`
- `quant_stress` → `bitcoin_radar.research.quant_stress`
- `cross_section` → `bitcoin_radar.research.cross_section`
- `perp_research` → `bitcoin_radar.research.perp_research`
- `selector_research` → `bitcoin_radar.research.selector_research`
- `liquidity_horizon` → `bitcoin_radar.research.liquidity_horizon`
- `diagnostics` → `bitcoin_radar.application.diagnostics`
