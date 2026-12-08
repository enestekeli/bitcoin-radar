import unittest,tempfile
from pathlib import Path
from watchlist import Watchlist
A='0x'+'a'*40
class WatchTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/'watch.db';self.w=Watchlist(self.path,lambda:1000)
    def test_identity_and_restart(self):
        self.w.change('add','ethereum',A.upper().replace('0X','0x'))
        self.w.change('add','ethereum',A);self.w.change('add','base',A)
        r=Watchlist(self.path).report()
        self.assertEqual(len(r['items']),2);self.assertTrue(all(x['address']==A for x in r['items']))
        self.w.change('remove','ethereum',A)
        self.assertEqual(self.w.report()['items'][0]['chain'],'base')
    def test_invalid(self):
        with self.assertRaises(ValueError):self.w.change('add','bad',A)
    def test_observation(self):
        self.w.change('add','base',A)
        class Radar:
            def history(self,c,t):return [dict(observed=300,price_usd=1,liquidity=100)]
        self.assertEqual(self.w.report(Radar())['items'][0]['observation_status'],'stale')
    def test_limit(self):
        for i in range(100):self.w.change('add','base','0x'+format(i,'040x'))
        with self.assertRaises(ValueError):self.w.change('add','base',A)
        self.assertEqual(len(self.w.report()['items']),100)
