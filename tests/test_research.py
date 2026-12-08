import unittest
from research import compare_periods,run_research
from engine import INTERVALS
NOW=1760000000000
def get(url,p):
    step=INTERVALS[p['interval']]*1000
    return [[t,'100','101','99','100','1',t+step-1,'100',1,'1','50',0] for t in range(p['startTime'],p['startTime']+p['limit']*step,step)]
class ResearchTests(unittest.TestCase):
    def test_same_window(self):
        x=compare_periods(get,7,NOW)
        self.assertEqual(len(x['results']),5)
        self.assertEqual(x['errors'],[])
        for r in x['results']:
            self.assertEqual(r['start_ms'],x['start_ms'])
            self.assertEqual(r['end_ms'],x['end_ms'])
    def test_partial(self):
        def broken(url,p):
            if p['interval']=='4h':raise OSError()
            return get(url,p)
        x=compare_periods(broken,7,NOW)
        self.assertEqual(len(x['results']),4)
        self.assertEqual(x['errors'][0]['interval'],'4h')
    def test_research(self):
        x=run_research(get,'1h',14,NOW)
        self.assertEqual(x['baseline']['metrics']['trade_count'],0)
        self.assertTrue(x['walk_forward']['folds'])
