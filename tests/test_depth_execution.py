import unittest
from orderbook import OrderBook
from depth_execution import walk,economics
from micro_markout import MarkoutStudy,COSTS,NS
def book():
    b=OrderBook()
    b.load_snapshot(dict(lastUpdateId=1,bids=[["99","1"],["98","2"]],asks=[["101","1"],["102","2"]]))
    b.apply(dict(e="depthUpdate",s="BTCUSDT",U=2,u=2,b=[],a=[]))
    return b

class DepthExecutionTests(unittest.TestCase):
    def test_walk_both_sides(self):
        b=book()
        self.assertAlmostEqual(walk(b,"buy",2)["vwap"],101.5)
        self.assertAlmostEqual(walk(b,"sell",2)["vwap"],98.5)
        self.assertEqual(walk(b,"buy",2)["levels"],2)
        self.assertIsNone(walk(b,"buy",4))
        self.assertIsNone(walk(b,"sell",4))
    def test_outside_snapshot_never_filled(self):
        b=book();b.apply(dict(e="depthUpdate",s="BTCUSDT",U=3,u=3,b=[],a=[["103","100"]]))
        self.assertIsNone(walk(b,"buy",4))
        b.reset();self.assertIsNone(walk(b,"buy",1))
    def test_cost_decomposition(self):
        r=economics((99,101,1,1,101.5),(99,101,1,1,98.5),1,COSTS[1])
        self.assertAlmostEqual(r["depth_impact_bps"],100)
        self.assertAlmostEqual(r["net_bps"],r["gross_bps"]-sum(r[k] for k in ("spread_cost_bps","depth_impact_bps","slippage_cost_bps","fee_cost_bps")))
    def test_markout_walk_and_censor(self):
        for size in (2,4):
            s=MarkoutStudy(depth_qty=size);b=book()
            s.depth(0,b);s.sample(0,dict(absorption_status="evaluated",candidates=[dict(kind="sell_absorption")]),{})
            s.depth(NS//2,b);s.depth(NS,b);s.depth(NS+NS//2,b)
            r=s.report()
            g=next(g for g in r["groups"] if g["kind"]=="sell_absorption" and g["scenario"]=="reference" and g["horizon_seconds"]==1)
            self.assertEqual(r["version"],"micro-markout-depth-v1")
            if size==2:
                self.assertEqual(g["resolved"],1);self.assertAlmostEqual(g["means"]["depth_impact_bps"],100)
            else:self.assertEqual(g["missing"],{"missing_displayed_depth":1})
