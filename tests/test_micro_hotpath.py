import random,unittest
from decimal import Decimal
from orderbook import OrderBook,ResyncRequired
from microstructure import MicroTape
from micro_patterns import evaluate

class HotPathTests(unittest.TestCase):
    def test_incremental_best_matches_full_scan(self):
        rng=random.Random(42);b=OrderBook()
        b.load_snapshot(dict(lastUpdateId=1,bids=[[str(i),"1"] for i in range(100,200)],asks=[[str(i),"1"] for i in range(201,301)]))
        for uid in range(2,3002):
            side=rng.randrange(2);price=rng.randrange(101,201) if side==0 else rng.randrange(201,300)
            change=[[str(price),str(rng.randrange(3))]]
            event=dict(e="depthUpdate",s="BTCUSDT",U=uid,u=uid,b=change if side==0 else [],a=change if side else [])
            self.assertTrue(b.apply(event))
            self.assertEqual(b.best_bid,max(b.bids));self.assertEqual(b.best_ask,min(b.asks))
    def test_delete_best_and_replace_in_same_event(self):
        b=OrderBook();b.load_snapshot(dict(lastUpdateId=1,bids=[["99","1"],["98","1"]],asks=[["101","1"],["102","1"]]))
        b.apply(dict(e="depthUpdate",s="BTCUSDT",U=2,u=2,b=[["99","0"],["98.5","2"]],a=[["101","0"],["101.5","2"]]))
        self.assertEqual((b.best_bid,b.best_ask),(Decimal("98.5"),Decimal("101.5")))
        b.apply(dict(e="depthUpdate",s="BTCUSDT",U=3,u=3,b=[["98.5","0"],["99.5","1"]],a=[]))
        self.assertEqual(b.best_bid,Decimal("99.5"))
        with self.assertRaises(ResyncRequired):b.apply(dict(e="depthUpdate",s="BTCUSDT",U=4,u=4,b=[["103","1"]],a=[]))
        self.assertIsNone(b.best_bid);self.assertIsNone(b.best_ask)
    def test_empty_side_resets_cache(self):
        b=OrderBook();b.load_snapshot(dict(lastUpdateId=1,bids=[["99","1"]],asks=[["101","1"]]))
        with self.assertRaises(ResyncRequired):b.apply(dict(e="depthUpdate",s="BTCUSDT",U=2,u=2,b=[["99","0"]],a=[]))
        self.assertIsNone(b.best_bid)
        self.assertEqual(b.bids,{})
    def test_recent_slice_matches_full_detector(self):
        rng=random.Random(73)
        now=[1000.]
        for cap in (100,12000):
            t=MicroTape(capacity=cap,wall=lambda:now[0],mono=lambda:now[0])
            for i in range(12000):
                ms=880000+i*10
                t.record(dict(T=ms,p=str(50000+rng.randrange(4)),q=".1",m=bool(rng.randrange(2))))
            for delta in (0,.5,1,2,2.001,60):
                now[0]=1000+delta
                expected=evaluate(list(t.rows) if delta<=2 else [],round(now[0]*1000))
                self.assertEqual(t.patterns(),expected)
            now[0]=1000.
