"""Compatibility alias; implementation lives in bitcoin_radar.application.server."""
import sys as _sys
from importlib import import_module as _import_module

if __name__ == "__main__":
    from pathlib import Path as _Path
    from runpy import run_module as _run_module
    _state = _run_module("bitcoin_radar.application.server",run_name="__main__",
                         init_globals={"_ENTRY_ROOT":_Path(__file__).resolve().parent})
else:
    _sys.modules[__name__] = _import_module("bitcoin_radar.application.server")
