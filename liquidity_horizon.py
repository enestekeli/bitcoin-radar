"""Compatibility alias; implementation lives in bitcoin_radar.research.liquidity_horizon."""
import sys as _sys
from importlib import import_module as _import_module

if __name__ == "__main__":
    _import_module("bitcoin_radar.research.liquidity_horizon").main()
else:
    _sys.modules[__name__] = _import_module("bitcoin_radar.research.liquidity_horizon")
