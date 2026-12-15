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
assert version('bitcoin-radar-primitives') == '0.1.0'
from bitcoin_radar.data.orderbook import OrderBook
from orderbook import OrderBook as OldBook
from bitcoin_radar.execution.costs import geometry
from trade_costs import geometry as old_geometry
assert OrderBook is OldBook and geometry is old_geometry
assert geometry(100,100,1,2)['eligible']
import bitcoin_radar
from pathlib import Path
assert Path(bitcoin_radar.__file__).resolve().is_relative_to(Path.cwd().resolve())
"""
        subprocess.run([str(python), "-I", "-c", code], cwd=path, env=env, check=True, timeout=30)


if __name__ == "__main__":
    main()
