import unittest
from decimal import Decimal
from types import SimpleNamespace
from micro_shadow import MicroShadow

NS=1_000_000_000

def book():
    b,a=Decimal("49999"),Decimal("50001")
    return SimpleNamespace(synchronized=True,bids={b:Decimal(1)},asks={a:Decimal(1)},bid_boundary=b,ask_boundary=a)
class Tape:
    def patterns(self,**kwargs):
        return dict(absorption_status="evaluated",sweep_status="insufficient",candidates=[dict(kind="sell_absorption")])
class Refill:
    def report(self,**kwargs):return dict(status="insufficient",candidates=[])

class ShadowTests(unittest.TestCase):
    def setUp(self):
        self.t=0;self.s=MicroShadow(clock=lambda:self.t)
    def depth(self,ns):
        self.t=ns;self.s.depth(ns,book())
    def trade(self,ns,wall=1000):
        self.t=ns;self.s.trade(ns,wall,Tape(),Refill())
    def group(self):
        return next(g for g in self.s.report()["study"]["groups"] if g["kind"]=="sell_absorption" and g["scenario"]=="moderate" and g["horizon_seconds"]==5)
    def test_no_browser_sampling_and_resolution(self):
        self.depth(0);self.trade(0);self.trade(1000000,1001)
        self.assertEqual(self.group()["candidates"],1)
        self.depth(NS//2)
        for i in range(1,6):self.depth(i*NS)
        self.depth(5*NS+NS//2)
        self.assertEqual(self.group()["resolved"],1)
        self.assertLess(self.group()["means"]["net_bps"],0)
        self.assertEqual(self.s.report()["study"]["samples"]["samples"],1)
    def test_reset_invalidates_pending(self):
        self.depth(0);self.trade(0)
        self.s.reset("trade_gap")
        self.assertEqual(self.group()["missing"],{"missing_trade_gap":1})
        self.assertEqual(self.s.report()["state"],"waiting")
    def test_stale_and_close(self):
        self.depth(0);self.trade(0);self.t=3*NS
        self.assertEqual(self.s.report()["state"],"waiting")
        self.s.close()
        self.assertEqual(self.s.report()["state"],"stopped")
        self.assertEqual(self.group()["pending"],0)
    def test_failure_isolated(self):
        self.depth(0)
        self.s.trade(0,1000,None,Refill())
        self.assertEqual(self.s.report()["state"],"failed")
        self.assertIsNone(self.s.report()["study"])
        self.depth(NS)
        self.assertEqual(self.s.report()["state"],"failed")
    def test_clock_backstep(self):
        self.depth(0);self.trade(0,2000)
        self.trade(NS//2,1000)
        self.assertEqual(self.group()["missing"],{"missing_wall_backstep":1})
        self.assertEqual(self.group()["candidates"],1)

    def test_fresh_trade_alone_does_not_mean_observing(self):
        self.depth(0);self.trade(0)
        self.assertEqual(self.s.report()["state"],"observing")
        self.trade(1500000000,2500)
        r=self.s.report()
        self.assertEqual(r["state"],"waiting");self.assertEqual(r["depth_age_ms"],1500)
        self.depth(3*NS+NS//2)
        self.t=4*NS
        self.assertEqual(self.s.report()["state"],"waiting")
        self.trade(4*NS,5000)
        self.assertEqual(self.s.report()["state"],"observing")
