import unittest
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from quant_lab import protocol
from quant_stress import stress_protocol,trial_configs,verify_reference,development_rows,REFERENCE

class QuantStressTests(unittest.TestCase):
    def test_locked_grid(self):
        p,_=stress_protocol()
        base,_=protocol()
        configs=trial_configs(base)
        self.assertEqual(len(configs),24)
        self.assertEqual(len({(n,c.strategy,c.min_target_cost_multiple) for n,c in configs}),24)
        self.assertEqual(p["expected_trials"],24)
        self.assertEqual({(c.fee_bps,c.slippage_bps) for _,c in configs},{(10,5),(15,10),(20,15)})
        for _,c in configs:
            self.assertEqual((c.allocation,c.risk_fraction,c.fast,c.slow,c.atr_stop,c.reward_multiple,c.trailing),
                             (.1,.005,21,50,2,2,False))
    def test_reference_guard(self):
        for s,(ret,n) in REFERENCE.items():
            verify_reference(s,dict(return_pct=ret,trade_count=n))
            with self.assertRaisesRegex(ValueError,"baseline drift"):
                verify_reference(s,dict(return_pct=ret+.01,trade_count=n))
            with self.assertRaisesRegex(ValueError,"baseline drift"):
                verify_reference(s,dict(return_pct=ret,trade_count=n+1))
    def test_no_reserved_months(self):
        base,_=protocol()
        seen=[]
        def loader(month,root):
            seen.append(month)
            return [],{}
        with TemporaryDirectory() as d:
            with self.assertRaisesRegex(ValueError,"coverage"):
                development_rows(base,Path(d),loader)
        self.assertEqual(len(seen),38)
        self.assertEqual(min(seen),date(2021,10,1))
        self.assertEqual(max(seen),date(2024,11,1))
