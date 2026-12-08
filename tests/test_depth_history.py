import unittest,tempfile
from pathlib import Path
from decimal import Decimal as D
from depth_history import buckets,DepthHistory
class DepthTests(unittest.TestCase):
    def test_coverage(self):
        self.assertIsNone(buckets({}, {},60000,False))
    def test_aggregation(self):
        r=buckets({D('59991'):D('2'),D('59999'):D('1'),D('59000'):D('3')},{D('60001'):D('1')},60000,True)
        self.assertEqual(r['levels'],[[59990,'bid',179981.0],[60000,'ask',60001.]])
    def test_boundary(self):
        r=buckets({D('59881'):D(1)},{},60001,True)
        self.assertEqual(r['levels'],[])
    def test_archive_gaps_restart(self):
        with tempfile.TemporaryDirectory() as d:
            now=[1800000000];path=Path(d)/'d.db'
            def live():
                return dict(status='live',book=dict(type='WebSocket synchronized spot book',band_covered=True,received_ms=now[0]*1000,age_seconds=.1,last_update_id=1,mid=60000,heatmap=buckets({D('59990'):D(1)},{D('60010'):D(1)},60000,True)))
            a=DepthHistory(path,live,lambda:now[0]);self.assertTrue(a.sample());self.assertFalse(a.sample())
            now[0]+=10;self.assertTrue(a.sample())
            b=DepthHistory(path,live,lambda:now[0]);r=b.report(5)
            self.assertEqual(len(r['samples']),2);self.assertEqual(r['samples'][1]['slot']-r['samples'][0]['slot'],10)
            now[0]+=15;self.assertEqual(b.report(5)['status'],'stale')
    def test_stale_not_archived(self):
        with tempfile.TemporaryDirectory() as d:
            a=DepthHistory(Path(d)/'d.db',lambda:{'status':'stale'},lambda:1800000000)
            self.assertFalse(a.sample());self.assertEqual(a.report(5)['status'],'empty')
