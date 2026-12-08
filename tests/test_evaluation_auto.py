import unittest,tempfile
from pathlib import Path
from evaluation import summarize
from auto_paper import AutoPaper

class EvaluationTests(unittest.TestCase):
    def row(self,i,obs,due,pct):
        return dict(id=i,observed_ms=obs,due_ms=due,interval='15m',mode='auto',bias='bullish',outcome_pct=pct,analysis=dict(version='v',assessment='reviewable',risk=dict(score=20,level='low')))
    def test_overlap_and_pending(self):
        x=summarize([self.row(1,1,5,1),self.row(2,2,6,-1),self.row(3,7,10,None)])
        g=x['groups'][0];self.assertEqual(g['excluded_overlap'],1)
        b=g['buckets'][0];self.assertEqual(b['resolved'],1);self.assertEqual(b['pending'],1);self.assertIsNone(b['directional_match_pct'])
    def test_incomplete(self):
        r=self.row(1,1,5,-3);r['analysis']['assessment']='insufficient_data'
        self.assertEqual(summarize([r])['groups'][0]['buckets'][0]['bucket'],'incomplete')
    def test_minimum(self):
        r=[self.row(i,i*10,i*10+5,1) for i in range(30)]
        b=summarize(r)['groups'][0]['buckets'][0];self.assertEqual(b['directional_match_pct'],100);self.assertEqual(b['sample_status'],'descriptive')

class AutoTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.now=1800000000.;self.bid=100.;self.ask=100.01
        self.auto=AutoPaper(Path(self.tmp.name)/'a.db',lambda:{},self.live,clock=lambda:self.now)
    def live(self):
        return dict(status='live',book=dict(type='WebSocket synchronized spot book',received_ms=int(self.now*1000),age_seconds=.1,bids=[[self.bid,100]],asks=[[self.ask,100]],last_update_id=1))
    def market(self):
        return dict(selected=dict(interval='15m',last_close_ms=int(self.now*1000)-1,price=100,atr=.5,strategy_signals={'adaptive':dict(entry=True,strategy='trend',regime='trending')}),analysis=dict(as_of_ms=int(self.now*1000),assessment='reviewable',technical_bias='bullish',risk=dict(level='low'),blockers=[],missing=[]))
    def test_disabled(self):
        self.auto.start();self.assertIsNone(self.auto.thread)
    def test_virtual_entry_no_pyramid(self):
        self.assertEqual(self.auto.evaluate(self.market())['side'],'buy')
        self.assertEqual(self.auto.evaluate(self.market())['state'],'hold')
        self.assertEqual(len(self.auto.report()['account']['fills']),1)
    def test_gate(self):
        m=self.market();m['analysis']['assessment']='insufficient_data'
        self.assertEqual(self.auto.evaluate(m)['state'],'skip')
    def test_stale(self):
        m=self.market();m['analysis']['as_of_ms']-=6000
        self.assertEqual(self.auto.evaluate(m)['state'],'skip')
    def test_exit(self):
        self.auto.evaluate(self.market());self.bid=90;self.ask=91
        self.assertEqual(self.auto.evaluate(self.market())['side'],'sell')
        self.assertEqual(self.auto.report()['account']['qty'],0)
