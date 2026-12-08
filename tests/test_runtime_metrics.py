import unittest
from runtime_metrics import RuntimeMetrics,percentile
from scripts.soak import sample,summary
class MetricsTests(unittest.TestCase):
    def test_bounded_and_no_query_labels(self):
        c=[10];cpu=[1];m=RuntimeMetrics(lambda:c[0],lambda:cpu[0],lambda:(100,200))
        for i in range(300):m.record('GET','/api/market',200,i/1000)
        m.record('GET','/secret?token=secret',503,.1)
        c[0]+=10;cpu[0]+=2;r=m.report()
        self.assertEqual(r['mean_cpu_pct_one_core'],20)
        a=r['routes'][0];self.assertEqual(a['count'],300);self.assertEqual(a['sample_count'],256)
        self.assertEqual(r['routes'][1]['route'],'GET other');self.assertEqual(r['routes'][1]['server_errors'],1)
        self.assertNotIn('secret',str(r))
    def test_percentile(self):
        self.assertEqual(percentile([1,2,3,4],.95),4);self.assertIsNone(percentile([],.95))
    def test_soak_partial(self):
        def fetch(path):
            if path=='/api/runtime':return dict(rss_bytes=100,cpu_seconds=1,threads=2)
            if path=='/api/live':return dict(status='stale',book=None,flow=None)
            raise OSError()
        r=sample(fetch,market=True);s=summary([r])
        self.assertEqual(s['runtime_success_pct'],100);self.assertEqual(s['book_available_pct'],0)
        self.assertEqual(s['market_attempts'],1);self.assertEqual(s['market_successes'],0)
    def test_cpu_reset(self):
        s=summary([dict(epoch=1,cpu_seconds=5),dict(epoch=2,cpu_seconds=1)])
        self.assertEqual(s['cpu_counter_resets'],1);self.assertIsNone(s['sampled_cpu_pct_one_core'])
