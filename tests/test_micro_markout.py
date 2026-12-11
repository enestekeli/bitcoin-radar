import tempfile,unittest
from decimal import Decimal
from types import SimpleNamespace
from micro_markout import MarkoutStudy,economics,COSTS,NS
from micro_archive import ArchiveRecorder
from micro_replay import replay

def book(bid=100,ask=101,size=1):
    b,a=Decimal(str(bid)),Decimal(str(ask));q=Decimal(str(size))
    return SimpleNamespace(synchronized=True,bids={b:q},asks={a:q},bid_boundary=b-1,ask_boundary=a+1)
def pattern(on=True):
    return dict(absorption_status="evaluated",sweep_status="insufficient",candidates=[dict(kind="sell_absorption")] if on else [])
def group(s,scenario="reference",horizon=1):
    return next(g for g in s.report()["groups"] if g["kind"]=="sell_absorption" and g["scenario"]==scenario and g["horizon_seconds"]==horizon)

class MarkoutTests(unittest.TestCase):
    def test_cost_breakdown_both_sides(self):
        for side in (1,-1):
            r=economics((100,101,1,1),(100,101,1,1),side,COSTS[0])
            self.assertAlmostEqual(r["gross_bps"],0)
            self.assertGreater(r["spread_cost_bps"],0)
            self.assertLess(r["net_bps"],0)
            self.assertAlmostEqual(r["net_bps"],r["gross_bps"]-r["spread_cost_bps"]-r["slippage_cost_bps"]-r["fee_cost_bps"])
    def test_delayed_quotes_and_actual_entry_horizon(self):
        s=MarkoutStudy();s.depth(0,book());s.sample(0,pattern(),{})
        s.depth(50_000_000,book(200,201));self.assertEqual(group(s)["entries"],0)
        s.depth(150_000_000,book(100,101));self.assertEqual(group(s)["entries"],1)
        s.depth(NS,book(110,111));self.assertEqual(group(s)["resolved"],0)
        s.depth(1_150_000_000,book(110,111));g=group(s)
        self.assertEqual(g["resolved"],1);self.assertEqual(g["means"]["entry_delay_ms"],150)
        self.assertAlmostEqual(g["means"]["gross_bps"],10/100.5*10000)
    def test_missing_size_and_gap(self):
        s=MarkoutStudy();s.depth(0,book());s.sample(0,pattern(),{})
        s.depth(150_000_000,book(size=.001))
        self.assertEqual(group(s)["missing"],{"missing_top_size":1})
        s.depth(2*NS,book())
        self.assertEqual(group(s,"severe")["missing"],{"missing_depth_gap":1})
    def test_no_quote_and_session_end_accounting(self):
        s=MarkoutStudy();s.sample(0,pattern(),{})
        self.assertEqual(group(s)["missing"],{"missing_signal_quote":1})
        s.reset("session_begin");s.depth(NS,book());s.sample(NS,pattern(),{})
        s.reset("session_end");g=group(s)
        self.assertEqual(g["candidates"],2);self.assertEqual(sum(g["missing"].values()),2);self.assertEqual(g["pending"],0)
    def test_rising_edge_and_unknown(self):
        s=MarkoutStudy();s.depth(0,book());s.sample(0,pattern(),{})
        s.sample(NS,pattern(),{});s.sample(2*NS,{},{});s.sample(3*NS,pattern(),{})
        self.assertEqual(group(s)["candidates"],1)
        s.sample(4*NS,pattern(False),{});s.sample(5*NS,pattern(),{})
        self.assertEqual(group(s)["candidates"],1)
        s.sample(21*NS,pattern(False),{});s.sample(22*NS,pattern(),{})
        self.assertEqual(group(s)["candidates"],2)
    def test_empty_groups_are_null(self):
        g=group(MarkoutStudy());self.assertIsNone(g["means"]["net_bps"])
        self.assertIsNone(g["positive_net_fraction"])
    def test_replay_wires_study(self):
        with tempfile.TemporaryDirectory() as d:
            a=ArchiveRecorder(d,reserve_bytes=0);a.start()
            try:
                t=1000000;seq=0
                def put(kind,payload,ms):
                    nonlocal seq
                    seq+=1
                    self.assertTrue(a.submit(kind,payload,t+ms,a.origin+ms*1000000))
                put("session_begin",{},0)
                put("snapshot",dict(lastUpdateId=1,bids=[["49999","1"]],asks=[["50001","1"]]),0)
                for i in range(120):
                    ms=i*250+1
                    put("event",dict(e="depthUpdate",s="BTCUSDT",U=i+2,u=i+2,b=[],a=[]),ms)
                    put("event",dict(e="aggTrade",s="BTCUSDT",a=i,T=t+ms,p="50000",q=".1",m=True),ms)
                put("session_end",{},30000)
            finally:a.close()
            result=replay(a.path,study=MarkoutStudy())
            self.assertTrue(result["clean_end"])
            g=next(x for x in result["study"]["groups"] if x["kind"]=="sell_absorption" and x["scenario"]=="reference" and x["horizon_seconds"]==1)
            self.assertGreater(g["resolved"],0);self.assertLess(g["means"]["net_bps"],0)
            self.assertEqual(g["candidates"],g["resolved"]+sum(g["missing"].values()))
    def test_reject_failed_capture(self):
        with tempfile.TemporaryDirectory() as d:
            a=ArchiveRecorder(d,reserve_bytes=0);a.start();a.queue_bytes=1
            a.submit("session_begin",{});a.close()
            with self.assertRaisesRegex(ValueError,"closed"):replay(a.path,study=MarkoutStudy())
