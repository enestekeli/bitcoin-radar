"""Compatibility and dependency direction checks for the package migration."""
import ast
import importlib
import pathlib
import pickle
import subprocess
import sys
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
MIGRATED = {
    "data_cache": "data.cache",
    "orderbook": "data.orderbook",
    "tradeflow": "data.tradeflow",
    "derivatives": "data.derivatives",
    "structure": "analysis.structure",
    "volume_profile": "analysis.volume_profile",
    "flow_context": "analysis.flow_context",
    "engine": "orchestration.engine",
    "micro_regime": "analysis.micro_regime",
    "walls": "analysis.walls",
    "strategies": "strategy.policies",
    "market_risk": "risk.market",
    "trade_costs": "execution.costs",
    "depth_execution": "execution.depth",
    "paper_limits": "simulation.limits",
    "scenarios": "research.scenarios",
    "evaluation": "research.evaluation",
    "venues": "providers.venues",
    "oi_history": "providers.oi_history",
    "system_log": "infra.system_log",
    "runtime_metrics": "infra.runtime_metrics",
    "analysis_history": "storage.analysis_history",
    "opportunities": "storage.opportunities",
    "depth_history": "storage.depth_history",
    "micro_checkpoint": "storage.micro_checkpoint",
    "paper": "simulation.ledger",
    "backtest": "simulation.backtest",
    "fusion": "orchestration.fusion",
    "micro_patterns": "analysis.micro_patterns",
    "microstructure": "analysis.microstructure",
    "micro_refill": "data.micro_refill",
    "micro_uncertainty": "research.micro_uncertainty",
    "micro_library": "storage.micro_library",
    "micro_archive": "storage.micro_archive",
    "micro_markout": "research.micro_markout",
    "micro_maker": "research.micro_maker",
    "micro_replay": "research.micro_replay",
    "micro_shadow": "research.micro_shadow",
    "micro_forward": "research.micro_forward",
    "micro_review": "research.micro_review",
    "live": "providers.live",
    "liquidations": "providers.liquidations",
    "sources": "orchestration.sources",
    "historical": "orchestration.historical",
    "news": "providers.news",
    "economic": "providers.economic",
    "fomc": "providers.fomc",
    "etf": "providers.etf",
    "macro_context": "providers.macro_context",
    "macro_surprise": "providers.macro_surprise",
    "holders": "providers.holders",
    "memes": "providers.memes",
    "chain_transfers": "providers.chain_transfers",
    "llm_explain": "providers.llm_explain",
    "launch_research": "providers.launch_research",
    "alerts": "infra.alerts",
    "watchlist": "storage.watchlist",
    "watch_scanner": "orchestration.watch_scanner",
    "watch_security": "orchestration.watch_security",
    "risk_monitor": "orchestration.risk_monitor",
    "auto_paper": "simulation.auto_paper",
    "research": "orchestration.research",
    "news_reaction": "orchestration.news_reaction",
    "gate_contrast": "research.gate_contrast"
}
ALLOWED = {
    "analysis": {"analysis"},
    "orchestration": {"analysis", "strategy", "orchestration", "data", "providers", "risk", "research", "infra", "simulation"},
    "data": {"data", "analysis"},
    "strategy": {"analysis", "strategy"},
    "risk": {"risk"},
    "execution": {"data", "execution"},
    "simulation": {"simulation", "orchestration", "strategy", "execution", "infra"},
    "providers": {"providers", "data", "analysis", "storage", "infra", "orchestration"},
    "infra": {"infra"},
    "storage": {"storage", "orchestration", "research", "execution", "infra", "providers"},
    "research": {"research", "data", "analysis", "storage", "execution", "orchestration"},
}


class ArchitectureTests(unittest.TestCase):
    def test_legacy_modules_are_same_objects(self):
        for old, path in MIGRATED.items():
            with self.subTest(module=old):
                self.assertIs(importlib.import_module(old), importlib.import_module("bitcoin_radar."+path))

    def test_import_orders_in_clean_processes(self):
        for reverse in (False, True):
            pairs = list(MIGRATED.items())
            if reverse:
                pairs.reverse()
            code = ["import importlib as i"]
            for old, path in pairs:
                names = [old, "bitcoin_radar."+path]
                if reverse:
                    names.reverse()
                code.append(f"assert i.import_module({names[0]!r}) is i.import_module({names[1]!r})")
            subprocess.run([sys.executable,"-c","\n".join(code)],cwd=ROOT,check=True,timeout=30)

    def test_shared_cache_and_exception_identity(self):
        from tradeflow import profile_key, FlowGap
        from bitcoin_radar.data import tradeflow
        from orderbook import ResyncRequired
        from bitcoin_radar.data.orderbook import ResyncRequired as NewError
        self.assertIs(profile_key,tradeflow.profile_key)
        self.assertIs(FlowGap,tradeflow.FlowGap)
        self.assertIs(ResyncRequired,NewError)

    def test_legacy_pickle_resolution(self):
        from paper_limits import Limits
        from bitcoin_radar.simulation.limits import Limits as NewLimits
        self.assertIs(pickle.loads(b"cpaper_limits\nLimits\n."),NewLimits)
        self.assertEqual(pickle.loads(pickle.dumps(Limits())),Limits())

    def test_storage_and_simulator_identity(self):
        from analysis_history import AnalysisHistory
        from bitcoin_radar.storage.analysis_history import AnalysisHistory as NewHistory
        from paper import PaperLedger
        from bitcoin_radar.simulation.ledger import PaperLedger as NewLedger
        from backtest import Config
        from bitcoin_radar.simulation.backtest import Config as NewConfig
        from unittest.mock import patch
        import depth_history
        from bitcoin_radar.storage import depth_history as canonical
        self.assertIs(AnalysisHistory, NewHistory)
        self.assertIs(PaperLedger, NewLedger)
        self.assertIs(Config, NewConfig)
        self.assertIs(pickle.loads(b"cbacktest\nConfig\n."), NewConfig)
        with patch("depth_history.log_event") as mocked:
            self.assertIs(canonical.log_event, mocked)

    def test_legacy_micro_cli_entry_points(self):
        for name in ["micro_markout","micro_maker","micro_replay","micro_forward","micro_review"]:
            with self.subTest(cli=name):
                r=subprocess.run([sys.executable,str(ROOT/(name+".py")),"--help"],
                    cwd=ROOT,capture_output=True,text=True,timeout=30)
                self.assertEqual(r.returncode,0,r.stderr)
                self.assertIn("usage:",r.stdout)

    def test_live_and_research_share_module_identity(self):
        from live import LiveMarket
        from bitcoin_radar.providers.live import LiveMarket as CanonicalLive
        from micro_archive import ArchiveRecorder
        from bitcoin_radar.storage.micro_archive import ArchiveRecorder as CanonicalArchive
        from micro_markout import Cost
        from bitcoin_radar.research.micro_markout import Cost as CanonicalCost
        from unittest.mock import patch
        import sources
        from bitcoin_radar.orchestration import sources as canonical
        self.assertIs(LiveMarket,CanonicalLive)
        self.assertIs(ArchiveRecorder,CanonicalArchive)
        self.assertIs(Cost,CanonicalCost)
        self.assertIs(pickle.loads(b"cmicro_markout\nCost\n."),CanonicalCost)
        with patch("sources.get") as mocked:
            self.assertIs(canonical.get,mocked)

    def test_context_collectors_and_research_identity(self):
        from research import LOCK, compare_strategies
        from bitcoin_radar.orchestration import research as canonical
        from watchlist import Watchlist
        from bitcoin_radar.storage.watchlist import Watchlist as NewWatchlist
        from auto_paper import AutoPaper
        from bitcoin_radar.simulation.auto_paper import AutoPaper as NewAutoPaper
        from unittest.mock import patch
        self.assertIs(LOCK, canonical.LOCK)
        self.assertIs(compare_strategies, canonical.compare_strategies)
        self.assertIs(Watchlist, NewWatchlist)
        self.assertIs(AutoPaper, NewAutoPaper)
        with patch("research.historical") as mocked:
            self.assertIs(canonical.historical, mocked)

    def test_package_has_no_legacy_or_reverse_layer_imports(self):
        for p in (ROOT/"bitcoin_radar").rglob("*.py"):
            layer=p.relative_to(ROOT/"bitcoin_radar").parts[0]
            if len(p.relative_to(ROOT/"bitcoin_radar").parts)==1:
                continue
            for node in ast.walk(ast.parse(p.read_text(encoding="utf-8"))):
                if isinstance(node,ast.Import):
                    names=[x.name for x in node.names]
                elif isinstance(node,ast.ImportFrom):
                    self.assertEqual(node.level,0,f"use explicit package imports in {p}")
                    names=[node.module or ""]
                else:
                    continue
                for name in names:
                    root=name.split(".")[0]
                    self.assertNotIn(root,MIGRATED,f"legacy import {name} in {p}")
                    if root=="bitcoin_radar":
                        target=name.split(".")[1]
                        self.assertIn(target,ALLOWED[layer],f"reverse or undeclared dependency {name} in {p}")
                    else:
                        if root=="websocket" and layer=="providers" and p.name in ("live.py","liquidations.py"):
                            continue  # Declared optional live extra, imported only inside stream methods.
                        self.assertIn(root,sys.stdlib_module_names,f"unexpected external/legacy dependency {name} in {p}")


if __name__=="__main__":
    unittest.main()
