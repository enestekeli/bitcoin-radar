import unittest
from datetime import datetime,timezone
from etf import parse,ETFCollector
from news_reaction import ReactionResearch,STEP
NOW=int(datetime(2026,12,8,20,tzinfo=timezone.utc).timestamp())
def fixture():
    return b'<table><tr><td></td><td>IBIT</td><td>FBTC</td><td>GBTC</td><td></td></tr><tr><td>07 Dec 2026</td><td>10.0</td><td>(3.0)</td><td>0.0</td><td>7.0</td></tr><tr><td>08 Dec 2026</td><td>-</td><td>-</td><td>-</td><td>0.0</td></tr></table>'
class ETFTests(unittest.TestCase):
    def test_missing(self):
        r=parse(fixture(),NOW)
        self.assertEqual(r['latest_complete']['reported_total_usdm'],7)
        self.assertIsNone(r['rows'][-1]['reported_total_usdm'])
        self.assertFalse(r['rows'][-1]['complete'])
        self.assertIsNone(r['five_reported_sessions_usdm'])
    def test_wrong_table(self):
        with self.assertRaises(ValueError):parse(b'<html>denied</html>',NOW)
    def test_bad_total(self):
        with self.assertRaises(ValueError):parse(fixture().replace(b'>7.0<',b'>70.0<'),NOW)
    def test_cache_failure(self):
        now=[NOW];calls=[]
        def fetch(*a,**k):
            calls.append(1)
            if len(calls)>1:raise OSError()
            return fixture()
        e=ETFCollector(fetch,lambda:now[0])
        self.assertEqual(e.report()['status'],'partial')
        self.assertEqual(e.report()['status'],'partial')
        now[0]+=901
        self.assertEqual(e.report()['status'],'stale')
class ReactionTests(unittest.TestCase):
    def test_future_pending(self):
        now=NOW*1000
        def get(url,p):
            return [[t,'100','102','99','101','1',t+STEP-1,'101',1,'1','50',0] for t in range(p['startTime'],p['startTime']+p['limit']*STEP,STEP)]
        r=ReactionResearch(get,lambda:NOW).report([dict(priority='high',title='test',first_seen=NOW-12*60)])
        self.assertEqual(r['status'],'ok');self.assertAlmostEqual(r['rows'][0]['after']['5'],1)
        self.assertIsNone(r['rows'][0]['after']['60'])
    def test_missing(self):
        r=ReactionResearch(lambda *a:[],lambda:NOW).report([dict(priority='high',title='test',first_seen=NOW-3600)])
        self.assertEqual(r['status'],'unavailable')
