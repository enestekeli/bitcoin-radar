import tempfile,unittest
from pathlib import Path
from watchlist import Watchlist
from watch_scanner import WatchScanner
A='0x'+'a'*40;P='0x'+'b'*40;NOW=1800000000
class ScannerTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.now=NOW;self.fail=False;self.calls=[]
        self.w=Watchlist(Path(self.tmp.name)/'w.db',lambda:self.now)
        self.w.change('add','ethereum',A)
        def get(url):
            self.calls.append(url)
            if self.fail:raise OSError()
            return [dict(chainId='ethereum',baseToken=dict(address=A,symbol='TEST'),pairAddress=P,pairCreatedAt=(NOW-30*86400)*1000,liquidity={'usd':100000},priceUsd='1.2')]
        self.s=WatchScanner(self.w,get,lambda:self.now)
    def test_old_pool_and_cache(self):
        self.assertEqual(self.s.scan(),1);self.assertEqual(self.s.scan(),0)
        r=self.w.report()['items'][0]
        self.assertEqual(r['dedicated']['status'],'observed');self.assertEqual(r['dedicated']['latest']['price_usd'],1.2)
        self.assertEqual(len(self.calls),1)
    def test_failure_preserves_observation(self):
        self.s.scan();self.now+=301;self.fail=True;self.s.scan()
        r=self.w.report()['items'][0]['dedicated']
        self.assertEqual(r['status'],'stale');self.assertEqual(r['latest']['price_usd'],1.2)
    def test_remove_cleans(self):
        self.s.scan();self.w.change('remove','ethereum',A);self.w.change('add','ethereum',A)
        self.assertIsNone(self.w.report()['items'][0]['dedicated'])
    def test_round_robin_budget(self):
        for i in range(12):self.w.change('add','base','0x'+format(i,'040x'))
        self.assertEqual(self.s.scan(),10);self.assertEqual(self.s.scan(),3);self.assertEqual(self.s.scan(),0)

    def test_inflight_remove_and_readd(self):
        original=self.s.get
        def get(url):
            self.w.change('remove','ethereum',A)
            self.now+=1
            self.w.change('add','ethereum',A)
            return original(url)
        self.s.get=get
        self.s.scan()
        self.assertIsNone(self.w.report()['items'][0]['dedicated'])
