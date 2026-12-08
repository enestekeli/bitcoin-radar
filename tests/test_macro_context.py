import unittest,tempfile
from datetime import date,timedelta
from macro_context import parse_series,matched,global_snapshot,MacroContext
TODAY=date(2026,12,8)
class MacroContextTests(unittest.TestCase):
    def test_parse(self):
        x=parse_series(b'observation_date,NASDAQCOM\n2026-12-04,100\n2026-12-07,.\n2026-12-08,101\n','NASDAQCOM',TODAY)
        self.assertEqual(x,{date(2026,12,4):100})
    def test_duplicate(self):
        with self.assertRaises(ValueError):parse_series(b'DATE,DXY\n2026-12-04,100\n2026-12-04,101','DXY',TODAY)
    def test_matched_returns(self):
        a={TODAY-timedelta(days=40-i):100+i*i for i in range(40)}
        b={d:v*2 for d,v in a.items() if d.weekday()<5}
        r=matched(a,b,TODAY,30);self.assertGreater(r['count'],15);self.assertAlmostEqual(r['correlation'],1)
    def test_constant(self):
        a={TODAY-timedelta(days=i):100 for i in range(1,31)}
        self.assertIsNone(matched(a,a,TODAY,30)['correlation'])
    def test_global(self):
        r={'data':dict(updated_at=100,market_cap_percentage={'btc':55},total_market_cap={'usd':1e12},total_volume={'usd':1e10},market_cap_change_percentage_24h_usd=-1)}
        self.assertEqual(global_snapshot(r,101)['btc_dominance_pct'],55)
        with self.assertRaises(ValueError):global_snapshot(r,1001)
    def test_failure(self):
        with tempfile.TemporaryDirectory() as d:
            def fail(*a,**k):raise OSError()
            r=MacroContext(fail,d,lambda:1800000000)
            self.assertEqual(r.peek()['status'],'not_loaded')
            self.assertEqual(r.report()['status'],'partial')
            self.assertIsNone(r.report()['global'])
