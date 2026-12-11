import unittest
from orderbook import OrderBook
from micro_refill import RefillTracker

class RefillTests(unittest.TestCase):
    def setUp(self):
        self.t=0.;self.uid=1
        self.book=OrderBook(clock=lambda:self.t)
        self.book.load_snapshot(dict(lastUpdateId=1,bids=[["50000","1"],["49900","1"]],asks=[["50001","1"],["50100","1"]]))
        self.r=RefillTracker(clock=lambda:self.t)
        self.depth()
    def depth(self,b=None,a=None,dt=.2):
        self.t+=dt;self.uid+=1
        self.book.apply(dict(e="depthUpdate",s="BTCUSDT",U=self.uid,u=self.uid,b=b or [],a=a or []))
        self.r.observe(self.book)
    def trade(self,side="bid",price=None,qty=".4"):
        self.r.trade(dict(m=side=="bid",p=price or ("50000" if side=="bid" else "50001"),q=qty))
    def warm(self):
        for _ in range(46):self.depth()
    def cycle(self,side="bid",trade=True,price=None):
        if trade:self.trade(side,price)
        if side=="bid":
            self.depth(b=[["50000",".6"]]);self.depth(b=[["50000","1"]])
        else:
            self.depth(a=[["50001",".6"]]);self.depth(a=[["50001","1"]])
    def test_both_sides(self):
        for side in ("bid","ask"):
            self.warm()
            for _ in range(3):self.cycle(side)
            r=self.r.report();self.assertEqual(r["status"],"evaluated")
            self.assertEqual(r["candidates"][0]["side"],side)
            self.assertEqual(r["candidates"][0]["cycles"],3)
            self.assertGreaterEqual(r["candidates"][0]["matched_quote"],60000)
            self.r.reset();self.depth()
    def test_no_trade_no_candidate(self):
        self.warm()
        for _ in range(4):self.cycle(trade=False)
        self.trade(price="49900")
        self.assertEqual(self.r.report()["candidates"],[])
    def test_wrong_price_and_side(self):
        self.warm()
        for _ in range(4):self.cycle(price="49900")
        for _ in range(4):
            self.trade("ask");self.cycle(trade=False)
        self.assertEqual(self.r.report()["candidates"],[])
    def test_repeated_increase_cannot_reuse_trade(self):
        self.warm();self.cycle()
        for _ in range(4):self.cycle(trade=False)
        self.trade()
        self.assertEqual(self.r.report()["candidates"],[])
    def test_reset_stale_and_best_change(self):
        self.warm()
        for _ in range(3):self.cycle()
        self.assertTrue(self.r.report()["candidates"])
        self.depth(b=[["50000","0"]])
        self.assertFalse(self.r.report()["candidates"])
        self.t+=2
        self.assertEqual(self.r.report()["status"],"insufficient")
        self.r.reset()
        self.assertEqual(self.r.report()["status"],"insufficient")
    def test_pending_expires(self):
        self.warm()
        for _ in range(4):
            self.trade();self.depth(dt=.6);self.cycle(trade=False)
        self.trade()
        self.assertEqual(self.r.report()["candidates"],[])
    def test_no_bootstrap_or_warmup_candidate(self):
        for _ in range(3):self.cycle()
        self.assertEqual(self.r.report()["status"],"insufficient")
