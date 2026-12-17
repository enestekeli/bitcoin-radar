"""Original checkout protocols and byte-identical installed wheel resources."""
from importlib.resources import files
from pathlib import Path

NAMES = frozenset(["prospective-v1.json","prospective-v2.json","quant_protocol.json","cost-stress-v1.json","cross-section-dev-v1.json","perp-direction-development-v1.json","selector-development-v1.json","liquidity-horizon-development-v1.json","funding-basis-carry-development-v1.json","funding-basis-carry-monthly-development-v1.json"])

def is_checkout(root):
    root = Path(root)
    return (root / "pyproject.toml").is_file() or (root / "research").is_dir()

def read_protocol(root, name):
    if name not in NAMES:
        raise ValueError("unknown frozen protocol")
    root = Path(root)
    if is_checkout(root):
        path = root / name if name == "quant_protocol.json" else root / "research" / name
        return path.read_bytes()
    return files("bitcoin_radar.research").joinpath("protocols",name).read_bytes()

def data_root(root, name, explicit=None):
    if explicit is not None:
        return Path(explicit).resolve()
    if not is_checkout(root):
        raise SystemExit("Installed research CLI requires --data-root")
    return Path(root) / name
