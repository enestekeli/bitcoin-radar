import tempfile,unittest
from micro_maker import MakerStudy,NS
from micro_archive import ArchiveRecorder
from micro_replay import replay
from orderbook import OrderBook

def book():
    b=OrderBook();b.load_snapshot(dict(lastUpdateId=1,bids=[["99","1"],["98","3"]],asks=[["101","2"],["102","3"]]))
    b.apply(dict(e="depthUpdate",s="BTCUSDT",U=2,u=2,b=[],a=[]));return b
def trade(q="1.01",p="99",t=1400,m=True):
    return dict(p=p,q=q,T=t,m=m)
class MakerTests(unittest.TestCase):
    def setup_episode(self):
        s=MakerStudy();b=book()
        s.trade(0,1000,trade(t=1000));s.depth(0,1000,b);s.depth(NS//4,1250,b)
        return s,b
    def test_queue_threshold_and_wrong_trade(self):
        s,b=self.setup_episode()
        s.trade(300000000,1300,trade(q="10",p="101",t=1300,m=False))
        s.trade(400000000,1400,trade(q="10",t=1250))
        self.assertEqual(s.report()["groups"][0]["modeled_filled"],0)
        s.trade(500000000,1500,trade(q="1.01",t=1500))
        self.assertEqual(s.report()["groups"][0]["modeled_filled"],1)
        self.assertEqual(s.report()["groups"][1]["modeled_filled"],0)
        s.trade(600000000,1600,trade(q="1",t=1600))
        self.assertEqual(s.report()["groups"][1]["modeled_filled"],1)
    def test_exit_and_cost_comparison(self):
        s,b=self.setup_episode();s.trade(500000000,1500,trade(q="2.01",t=1500))
        for i in range(1,12):
            ns=i*500000000;wall=1000+ns//1000000
            s.trade(ns,wall,trade(q=".01",p="101",t=wall,m=False));s.depth(ns,wall,b)
        for g in s.report()["groups"]:
            self.assertEqual(g["resolved"],1)
            self.assertLess(g["means"]["net_bps"],0)
            self.assertEqual(g["paired_taker"]["count"],1)
            self.assertGreater(g["paired_taker"]["maker_net_bps"],g["paired_taker"]["taker_net_bps"])
    def test_cancels_not_fills_and_reset(self):
        s,b=self.setup_episode()
        b.apply(dict(e="depthUpdate",s="BTCUSDT",U=3,u=3,b=[["99","0"]],a=[]))
        s.depth(500000000,1500,b)
        for g in s.report()["groups"]:
            self.assertEqual(g["modeled_filled"],0);self.assertEqual(g["censored_prefill"],1)
        s.reset("session_end");self.assertEqual(s.report()["groups"][0]["pending"],0)
    def test_expiry_and_gap_separate(self):
        s,b=self.setup_episode()
        for i in range(1,12):
            ns=i*500000000;wall=1000+ns//1000000
            s.trade(ns,wall,trade(q=".01",p="101",t=wall,m=False));s.depth(ns,wall,b)
        self.assertEqual(s.report()["groups"][0]["expired_unfilled"],1)
        s,b=self.setup_episode();s.depth(2*NS,3000,b)
        self.assertEqual(s.report()["groups"][0]["censor_reasons"]["censored_depth_gap"],1)
    def test_archive_integration_and_gap(self):
        with tempfile.TemporaryDirectory() as d:
            a=ArchiveRecorder(d,reserve_bytes=0);a.start()
            def put(ms,kind,p):self.assertTrue(a.submit(kind,p,1000000+ms,a.origin+ms*1000000))
            def depth(ms,u):put(ms,"event",dict(e="depthUpdate",s="BTCUSDT",U=u,u=u,b=[],a=[]))
            def tick(ms,u,q):put(ms,"event",dict(e="aggTrade",s="BTCUSDT",a=u,T=1000000+ms,p="99",q=q,m=True))
            put(0,"session_begin",{});put(1,"snapshot",dict(lastUpdateId=1,bids=[["99","1"]],asks=[["101","2"]]))
            tick(2,1,".01");depth(3,2);depth(300,3);tick(400,2,"2.01");tick(500,4,"1")
            put(600,"session_end",{});a.close()
            result=replay(a.path,maker=MakerStudy())
            self.assertEqual(result["trade_gaps"],1)
            for g in result["maker"]["groups"]:
                self.assertEqual(g["modeled_filled"],1);self.assertEqual(g["censored_postfill"],1)
                self.assertEqual(g["censor_reasons"]["censored_trade_gap"],1)
