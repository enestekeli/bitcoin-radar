"""Compatibility alias; implementation lives in bitcoin_radar.analysis.micro_patterns."""
import sys as _sys
from importlib import import_module as _import_module

_sys.modules[__name__] = _import_module("bitcoin_radar.analysis.micro_patterns")
