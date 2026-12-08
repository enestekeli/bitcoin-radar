import tempfile,unittest
from pathlib import Path
from watchlist import Watchlist
from watch_security import WatchSecurity,changes
A='0x'+'a'*40
class SecurityTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.now=1800000000.;self.raw={'is_honeypot':'0'};self.fail=False;self.calls=0
        self.w=Watchlist(Path(self.tmp.name)/'w.db',lambda:self.now);self.w.change('add','ethereum',A)
        def get(url,p):
            self.calls+=1
            if self.fail:raise OSError()
            return {'code':1,'result':{A:self.raw}}
        self.s=WatchSecurity(self.w,get,lambda:self.now)
    def result(self):return self.w.report()['items'][0]['security_refresh']
    def test_refresh_and_new_flag(self):
        self.assertEqual(self.s.scan(),1);self.assertEqual(self.s.scan(),0)
        self.assertEqual(self.result()['latest']['status'],'partial')
        self.now+=1801;self.raw={'is_honeypot':'1'};self.s.scan()
        self.assertEqual(self.result()['latest']['status'],'critical_flags')
        self.assertEqual(self.result()['changes']['new_flags'],['is_honeypot'])
    def test_error_preserves_old(self):
        self.s.scan();self.now+=1801;self.fail=True;self.s.scan()
        r=self.result();self.assertEqual(r['status'],'stale');self.assertEqual(r['latest']['status'],'partial')
    def test_remove_clears(self):
        self.s.scan();self.w.change('remove','ethereum',A);self.now+=1;self.w.change('add','ethereum',A)
        self.assertIsNone(self.result())
    def test_missing_not_resolved(self):
        r=changes({'flags':[{'code':'is_honeypot'}]},{'flags':[]})
        self.assertEqual(r['no_longer_reported'],['is_honeypot']);self.assertIn('do not prove',r['scope'])
    def test_unknown_response(self):
        self.raw={};self.s.scan()
        self.assertEqual(self.result()['status'],'unavailable');self.assertIsNone(self.result()['latest'])
