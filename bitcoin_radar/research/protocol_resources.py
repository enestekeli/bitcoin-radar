"""Use original checkout protocols; installed wheel has byte-identical resources."""
from importlib.resources import files
from pathlib import Path

NAMES = frozenset(("prospective-v1.json", "prospective-v2.json"))

def read_protocol(root, name):
    if name not in NAMES:
        raise ValueError("unknown frozen protocol")
    root = Path(root)
    # A checkout must fail closed if its original protocol is missing.
    if (root / "pyproject.toml").is_file() or (root / "research").is_dir():
        return (root / "research" / name).read_bytes()
    return files("bitcoin_radar.research").joinpath("protocols",name).read_bytes()
