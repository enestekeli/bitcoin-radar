"""Compatibility alias; implementation lives in bitcoin_radar.research.prospective_coverage."""
import sys as _sys
from importlib import import_module as _import_module

_sys.modules[__name__] = _import_module("bitcoin_radar.research.prospective_coverage")
