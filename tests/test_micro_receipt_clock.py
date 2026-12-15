import unittest
from decimal import Decimal
from tradeflow import TradeFlow,profile_key
from volume_profile import profile
from microstructure import MicroTape
from micro_refill import RefillTracker
from orderbook import OrderBook

class ReceiptClockTests(unittest.TestCase):
    def test_trade_validation_uses_explicit_receipt(self):
        f=TradeFlow(clock=lambda:2000)
        e=dict(e="aggTrade",s="BTCUSDT",a=1,T=1000000,p="50000",q=".1",m=True)
        self.assertTrue(f.apply(e,now=1000))
    def test_processing_delay_does_not_change_patterns(self):
        tape=MicroTape(wall=lambda:2000,mono=lambda:2000)
        for i in range(45):
            t=989000+i*250
            tape.record(dict(T=t,p="50000",q=".1",m=True),received_mono=t/1000)
        self.assertEqual(tape.patterns()["absorption_status"],"insufficient")
        p=tape.patterns(now_ms=1000000,received_mono=1000)
        self.assertEqual(p["candidates"][0]["kind"],"sell_absorption")
    def test_refill_receipt_clock(self):
        b=OrderBook();b.load_snapshot(dict(lastUpdateId=1,bids=[["50000","1"]],asks=[["50001","1"]]))
        r=RefillTracker(clock=lambda:99999.)
        for i in range(1,62):
            b.apply(dict(e="depthUpdate",s="BTCUSDT",U=i+1,u=i+1,b=[],a=[]))
            r.observe(b,now=i*.2)
        # Identical receipt timestamp; avoid a tiny negative float age from
        # comparing 61*.2 against the independently rounded literal 12.2.
        stamp=61*.2
        r.trade(dict(p="50000",q=".1",m=True),now=stamp)
        self.assertEqual(r.report(now=stamp)["status"],"evaluated")
        self.assertEqual(r.report()["status"],"insufficient")
    def test_refill_rejects_real_receipt_regression(self):
        b=OrderBook()
        b.load_snapshot(dict(lastUpdateId=1,bids=[["50000","1"]],asks=[["50001","1"]]))
        r=RefillTracker(clock=lambda:99999.)
        # Exactly representable binary fractions, shared timestamps.
        for i in range(1,50):
            b.apply(dict(e="depthUpdate",s="BTCUSDT",U=i+1,u=i+1,b=[],a=[]))
            r.observe(b,now=i/4)
        stamp=49/4
        event=dict(p="50000",q=".1",m=True)
        r.trade(event,now=stamp)
        self.assertEqual(r.report(now=stamp)["status"],"evaluated")
        self.assertEqual(r.report(now=stamp-.25)["status"],"insufficient")
        r.trade(event,now=stamp-.25)
        self.assertEqual(r.report(now=stamp)["status"],"insufficient")

    def test_profile_cache_bounded_and_equivalent(self):
        profile_key.cache_clear()
        now=[1000.]
        f=TradeFlow(clock=lambda:now[0])
        for i in range(5000):
            now[0]=1000+i*.05
            f.apply(dict(e="aggTrade",s="BTCUSDT",a=i,T=int(now[0]*1000),p=str(50000+i),q=".01",m=bool(i%2)))
        self.assertEqual(f.metrics(include_profile=True)["profile"],profile(f.events))
        self.assertLessEqual(profile_key.cache_info().currsize,4096)
        self.assertEqual(profile_key(Decimal("50009.99")),5000)
