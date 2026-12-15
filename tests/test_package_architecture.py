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
    "fusion": "orchestration.fusion"
}
ALLOWED = {
    "analysis": {"analysis"},
    "orchestration": {"analysis", "strategy", "orchestration"},
    "data": {"data", "analysis"},
    "strategy": {"analysis", "strategy"},
    "risk": {"risk"},
    "execution": {"data", "execution"},
    "simulation": {"simulation", "orchestration", "strategy", "execution"},
    "providers": {"providers"},
    "infra": {"infra"},
    "storage": {"storage", "orchestration", "research", "execution", "infra"},
    "research": {"research"},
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
                        self.assertIn(root,sys.stdlib_module_names,f"unexpected external/legacy dependency {name} in {p}")


if __name__=="__main__":
    unittest.main()
