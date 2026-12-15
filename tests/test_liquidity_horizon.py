import tempfile,unittest
from pathlib import Path
from orderbook import OrderBook
from micro_archive import ArchiveRecorder
from micro_markout import MarkoutStudy,NS
from liquidity_horizon import HorizonStudy,HORIZONS,protocol,review,primary_screen

def book():
    b=OrderBook();b.load_snapshot(dict(lastUpdateId=1,bids=[["49999","1"],["49800","1"]],asks=[["50001","1"],["50200","1"]]))
    b.apply(dict(e="depthUpdate",s="BTCUSDT",U=2,u=2,b=[],a=[]));return b

class HorizonTests(unittest.TestCase):
    def test_fixed_protocol_and_legacy(self):
        p,_=protocol();self.assertEqual(tuple(p["horizons_seconds"]),HORIZONS)
        self.assertEqual(MarkoutStudy().report()["horizons_seconds"],[1,5,15])
        self.assertEqual(len(HorizonStudy().report()["groups"]),90)
    def test_all_horizons_resolve_without_scanning_future(self):
        s=HorizonStudy();b=book();s.depth(0,b)
        s.sample(0,dict(absorption_status="evaluated",candidates=[dict(kind="sell_absorption")]),{})
        self.assertEqual(len(s.pending),30)
        for i in range(1,1803):s.depth(i*NS//2,b)
        rows=[g for g in s.report()["groups"] if g["kind"]=="sell_absorption"]
        self.assertEqual(len(rows),15);self.assertTrue(all(g["resolved"]==1 for g in rows))
        self.assertFalse(s.pending)
    def test_gap_censors_long_pending(self):
        s=HorizonStudy();b=book();s.depth(0,b)
        s.sample(0,dict(absorption_status="evaluated",candidates=[dict(kind="sell_absorption")]),{})
        s.depth(NS//2,b);s.depth(2*NS,b)
        rows=[g for g in s.report()["groups"] if g["kind"]=="sell_absorption"]
        self.assertTrue(all(g["missing"]=={"missing_depth_gap":1} for g in rows))
        self.assertFalse(s.pending)
    def test_closed_capture_batch_and_duplicate(self):
        with tempfile.TemporaryDirectory() as d:
            a=ArchiveRecorder(d,reserve_bytes=0);a.start()
            a.submit("session_begin",{},1000,a.origin)
            a.submit("session_end",{},2000,a.origin+NS);a.close()
            r=review([a.path]);self.assertEqual(r["pooled"]["status"],"descriptive_only")
            self.assertEqual(len(r["pooled"]["groups"]),90)
            self.assertEqual(len(r["primary_screen"]),6)
            self.assertTrue(all(x["status"]=="insufficient" for x in r["primary_screen"]))
            self.assertEqual(review([a.path,a.path])["pooled"]["status"],"not_pooled")
