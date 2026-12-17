from fractions import Fraction
import sys
from pathlib import Path
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from market_execution_costs import economics,evaluate,continuous,quote_grid,SCENARIOS,QTY_FIXED8,STEP


def quote(b=9999,a=10001,qty=QTY_FIXED8,gen=1):
    return dict(bid=b,ask=a,bid_qty=qty,ask_qty=qty,session=1,generation=gen)


def tick(q=None,s=1):
    return dict(quote=q,signals={"imbalance":s})


class CostTests(unittest.TestCase):
    def test_flat_market_exact_cost(self):
        for side in (-1,1):
            r=economics(quote(),quote(),side,5,1)
            self.assertEqual(r["gross_mid_bps"],0)
            self.assertEqual(r["spread_bps"],2)
            self.assertEqual(r["slippage_bps"],2)
            self.assertEqual(r["fee_bps"],Fraction(100000001,10000000))
            self.assertEqual(r["net_bps"],-r["spread_bps"]-r["slippage_bps"]-r["fee_bps"])

    def test_direction_and_spread(self):
        e,x=quote(),quote(10099,10101)
        self.assertEqual(economics(e,x,1,0,0)["net_bps"],98)
        self.assertEqual(economics(e,x,-1,0,0)["net_bps"],-102)

    def test_delay_and_end_censor(self):
        grid=[tick(quote(9999+100*i,10001+100*i)) for i in range(3)]
        r=evaluate(grid,"imbalance",1,"spot",SCENARIOS["baseline"])
        self.assertEqual(r["counts"]["completed"],1)
        self.assertEqual(r["counts"]["exit_censored"],1)
        self.assertEqual(r["counts"]["entry_unavailable"],1)
        self.assertAlmostEqual(r["mean"]["gross_mid_bps"],100*10000/10100)

    def test_spot_short_and_depth(self):
        grid=[tick(quote(),-1) for _ in range(3)]
        r=evaluate(grid,"imbalance",1,"spot",SCENARIOS["baseline"])
        self.assertEqual(r["counts"]["spot_short_skipped"],3)
        self.assertEqual(r["counts"]["completed"],0)
        self.assertEqual(evaluate(grid,"imbalance",1,"usdt_perpetual",SCENARIOS["baseline"])["counts"]["completed"],1)
        grid[1]=tick(quote(qty=QTY_FIXED8-1),-1)
        r=evaluate(grid,"imbalance",1,"usdt_perpetual",SCENARIOS["baseline"])
        self.assertEqual(r["counts"]["entry_depth_insufficient"],1)

    def test_discontinuity_censors_entered_position(self):
        grid=[tick(quote()),tick(quote()),tick(quote(gen=2))]
        self.assertFalse(continuous(grid,1,2))
        r=evaluate(grid,"imbalance",1,"spot",SCENARIOS["baseline"])
        self.assertEqual(r["counts"]["modeled_entries"],1)
        self.assertEqual(r["counts"]["exit_censored"],1)
        self.assertIsNone(r["mean"]["net_bps"])

    def test_replay_quote_mismatch(self):
        feature=dict(grid_second=1,decision_mono_ns=STEP,quote={"wrong":1})
        with self.assertRaises(ValueError):
            quote_grid([feature],[],1)


if __name__=="__main__":
    unittest.main()
