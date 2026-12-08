import unittest,tempfile
from pathlib import Path
from paper import PaperLedger
def live(now=100):
    return dict(status='live',book=dict(type='WebSocket synchronized spot book',received_ms=now*1000,age_seconds=.1,last_update_id=1,bids=[[99,10]],asks=[[100,10]]))
class PaperTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.now=100;self.p=PaperLedger(Path(self.tmp.name)/'p.db',clock=lambda:self.now)
    def tearDown(self):self.tmp.cleanup()
    def test_roundtrip(self):
        self.p.place('buy',100,'test_request_0001',live())
        self.assertAlmostEqual(self.p.report(live())['cash'],9900)
        self.p.place('sell',0,'test_request_0002',live())
        r=self.p.report(live());self.assertEqual(r['qty'],0);self.assertLess(r['cash'],10000);self.assertAlmostEqual(r['realized_pnl'],r['cash']-10000)
    def test_stale(self):
        self.now=103
        with self.assertRaises(ValueError):self.p.place('buy',100,'test_request_0001',live())
        self.assertEqual(self.p.report(live())['cash'],10000)
    def test_duplicate(self):
        a=self.p.place('buy',100,'test_request_0001',live())
        b=self.p.place('buy',100,'test_request_0001',{})
        self.assertEqual(a,b);self.assertEqual(len(self.p.report(live())['fills']),1)
        with self.assertRaises(ValueError):self.p.place('buy',200,'test_request_0001',live())
    def test_liquidity(self):
        with self.assertRaises(ValueError):self.p.place('buy',10000,'test_request_0001',live())
    def test_no_short(self):
        with self.assertRaises(ValueError):self.p.place('sell',0,'test_request_0001',live())
    def test_no_stale_mark(self):
        self.p.place('buy',100,'test_request_0001',live())
        self.now=103;self.assertIsNone(self.p.report(live())['equity'])
    def test_persistence(self):
        self.p.place('buy',100,'test_request_0001',live())
        p=PaperLedger(Path(self.tmp.name)/'p.db',clock=lambda:self.now)
        self.assertEqual(p.report(live())['cash'],9900)
