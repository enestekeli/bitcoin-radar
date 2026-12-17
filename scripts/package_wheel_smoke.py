"""Install the built primitives wheel into a clean venv, test outside checkout."""
import os
from pathlib import Path
import subprocess
import tempfile
import venv


def main():
    root = Path(__file__).resolve().parents[1]
    wheels = list((root / "dist").glob("bitcoin_radar_primitives-*.whl"))
    if len(wheels) != 1:
        raise ValueError("expected exactly one primitives wheel")
    env = os.environ.copy()
    env.pop("PYTHONPATH", None)
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp).resolve()
        venv.EnvBuilder(with_pip=True).create(path / "venv")
        python = path / "venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
        subprocess.run([str(python), "-m", "pip", "install", "--no-index", "--no-deps", str(wheels[0])],
                       cwd=path, env=env, check=True, timeout=120)
        code = """
from importlib.metadata import version
assert version('bitcoin-radar-primitives') == '0.6.0'
from bitcoin_radar.data.orderbook import OrderBook
from orderbook import OrderBook as OldBook
from bitcoin_radar.execution.costs import geometry
from trade_costs import geometry as old_geometry
assert OrderBook is OldBook and geometry is old_geometry
assert geometry(100,100,1,2)['eligible']
from bitcoin_radar.storage.analysis_history import AnalysisHistory
from analysis_history import AnalysisHistory as OldHistory
from bitcoin_radar.simulation.backtest import Config
from backtest import Config as OldConfig
from bitcoin_radar.simulation.ledger import PaperLedger
from paper import PaperLedger as OldLedger
from bitcoin_radar.providers.venues import quote
from venues import quote as old_quote
assert AnalysisHistory is OldHistory and Config is OldConfig
assert PaperLedger is OldLedger and quote is old_quote
Config().validate()
from bitcoin_radar.providers.live import LiveMarket
from live import LiveMarket as OldLive
from bitcoin_radar.research.micro_markout import MarkoutStudy
from micro_markout import MarkoutStudy as OldStudy
from bitcoin_radar.storage.micro_archive import ArchiveRecorder
from micro_archive import ArchiveRecorder as OldArchive
from bitcoin_radar.orchestration.sources import get
from sources import get as old_get
assert LiveMarket is OldLive and MarkoutStudy is OldStudy
assert ArchiveRecorder is OldArchive and get is old_get
from bitcoin_radar.orchestration.research import LOCK
from research import LOCK as OldLock
from bitcoin_radar.providers.economic import EconomicCalendar
from economic import EconomicCalendar as OldCalendar
from bitcoin_radar.providers.news import NewsCollector
from news import NewsCollector as OldNews
from bitcoin_radar.storage.watchlist import Watchlist
from watchlist import Watchlist as OldWatchlist
from bitcoin_radar.simulation.auto_paper import AutoPaper
from auto_paper import AutoPaper as OldAutoPaper
assert LOCK is OldLock and EconomicCalendar is OldCalendar
assert NewsCollector is OldNews and Watchlist is OldWatchlist
assert AutoPaper is OldAutoPaper
import app
from bitcoin_radar.application import server
from bitcoin_radar.research.prospective_review import protocol as v1
from bitcoin_radar.research.prospective_v2 import protocol as v2
from prospective_v2 import protocol as old_v2
assert app is server and v2 is old_v2
assert v1()[0]['protocol']=='prospective-shadow-v1'
assert v2()[0]['protocol']=='prospective-shadow-v2'
from bitcoin_radar.research.protocol_resources import NAMES, read_protocol
from bitcoin_radar.research.quant_lab import protocol as quant
from bitcoin_radar.research.quant_stress import stress_protocol
from bitcoin_radar.research.cross_section import protocol as cross
from bitcoin_radar.research.perp_research import protocol as perp
from bitcoin_radar.research.selector_research import protocol as selector
from bitcoin_radar.research.liquidity_horizon import protocol as liquidity
from bitcoin_radar.research.carry_research import protocol as carry
from bitcoin_radar.research.carry_monthly import protocol as carry_monthly
assert len(NAMES)==10
assert 'funding-basis-carry-development-v1.json' in NAMES
for reader in (quant,stress_protocol,cross,perp,selector,liquidity,carry,carry_monthly):
    payload,digest=reader()
    assert isinstance(payload,dict) and len(digest)==64
import bitcoin_radar
from pathlib import Path
assert Path(bitcoin_radar.__file__).resolve().is_relative_to(Path.cwd().resolve())
"""
        subprocess.run([str(python), "-I", "-c", code], cwd=path, env=env, check=True, timeout=30)
        for name in ["micro_markout","micro_maker","micro_replay","micro_forward","micro_review"]:
            subprocess.run([str(python), "-I", "-m", name, "--help"], cwd=path, env=env, check=True, timeout=30)

        for name in ["quant_lab","quant_review","quant_stress","cross_section","perp_research","selector_research","liquidity_horizon","diagnostics"]:
            subprocess.run([str(python), "-I", "-m", name, "--help"], cwd=path, env=env, check=True, timeout=30)
        for name in ["quant_lab","quant_stress","cross_section","perp_research","selector_research"]:
            blocked=subprocess.run([str(python), "-I", "-m", name], cwd=path, env=env, capture_output=True, text=True, timeout=30)
            if blocked.returncode == 0 or "requires --data-root" not in blocked.stderr:
                raise AssertionError(f"{name}: missing installed data-root guard: {blocked.stderr}")


if __name__ == "__main__":
    main()
