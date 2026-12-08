import tempfile,unittest
from pathlib import Path
from opportunities import OpportunityLog
from paper_limits import Limits
class OpportunityTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.now=1800000000.;self.log=OpportunityLog(Path(self.tmp.name)/'o.db',lambda:self.now)
    def market(self):
        return dict(selected=dict(interval='1h',last_close_ms=int(self.now*1000)-1,price=100,atr=.1,strategy_signals={'adaptive':dict(entry=True,strategy='trend',regime='trending')}),analysis=dict(version='test',risk={'level':'high'},blockers=['risk']))
    def live(self):
        return dict(status='live',book=dict(received_ms=int(self.now*1000),age_seconds=.1,bids=[[99.99,1]],asks=[[100.01,1]]))
    def test_dedup_and_later_decision(self):
        m=self.market();d={'state':'skip','reason':'entry gates not met'}
        self.assertTrue(self.log.record(m,d,Limits(),self.live()));self.assertFalse(self.log.record(m,d,Limits(),self.live()))
        self.assertTrue(self.log.record(m,{'state':'virtual_fill','side':'buy','reason':'entry'},Limits(),self.live()))
        r=self.log.report();self.assertEqual(len(r['items']),2)
        self.assertEqual(r['items'][0]['risk']['level'],'high');self.assertFalse(r['items'][0]['costs']['eligible'])
    def test_exact_future_close(self):
        self.log.record(self.market(),{'state':'shadow_only','reason':'disabled'},Limits(),self.live())
        old=self.log.report()['items'][0];self.now=old['due_ms']/1000+1
        m=self.market();m['selected']['strategy_signals']={};m['selected']['candles']=[dict(end=old['due_ms'],c=102)]
        self.log.record(m,{},Limits())
        self.assertAlmostEqual(self.log.report()['items'][0]['outcome_pct'],2)
    def test_no_live_reference(self):
        self.log.record(self.market(),{'state':'skip','reason':'stale'},Limits())
        r=self.log.report()['items'][0];self.assertIsNone(r['live_mid']);self.assertIsNone(r['outcome_pct'])
    def test_no_signal(self):
        m=self.market();m['selected']['strategy_signals']={}
        self.assertFalse(self.log.record(m,{},Limits(),self.live()))
