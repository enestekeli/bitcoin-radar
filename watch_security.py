"""Compatibility alias; implementation lives in bitcoin_radar.orchestration.watch_security."""
import sys as _sys
from importlib import import_module as _import_module

_sys.modules[__name__] = _import_module("bitcoin_radar.orchestration.watch_security")
