import unittest,threading
from concurrent.futures import ThreadPoolExecutor
from urllib.error import HTTPError
from data_cache import DataCache,CachedFailure
class CacheTests(unittest.TestCase):
    def test_copy_and_expiration(self):
        now=[10];c=DataCache(clock=lambda:now[0]);calls=[]
        def fetch():calls.append(1);return {'a':[1]}
        a=c.get('x',5,fetch);a['a'].append(2)
        self.assertEqual(c.get('x',5,fetch),{'a':[1]});self.assertEqual(len(calls),1)
        now[0]+=5;c.get('x',5,fetch);self.assertEqual(len(calls),2)
    def test_single_flight(self):
        c=DataCache();started=threading.Event();release=threading.Event();calls=[]
        def fetch():calls.append(1);started.set();release.wait(2);return 7
        with ThreadPoolExecutor(max_workers=2) as e:
            a=e.submit(c.get,'x',5,fetch);self.assertTrue(started.wait(1))
            b=e.submit(c.get,'x',5,fetch);release.set()
            self.assertEqual(a.result(),7);self.assertEqual(b.result(),7)
        self.assertEqual(len(calls),1)
    def test_failure_backoff_no_stale(self):
        now=[10];c=DataCache(clock=lambda:now[0]);c.get('x',1,lambda:1);now[0]+=2
        def fail():raise HTTPError('https://example.com',451,'restricted',None,None)
        with self.assertRaises(HTTPError):c.get('x',1,fail)
        with self.assertRaises(CachedFailure):c.get('x',1,lambda:2)
        now[0]+=120;self.assertEqual(c.get('x',1,lambda:2),2)
    def test_capacity(self):
        c=DataCache(2)
        for i in range(5):c.get(i,10,lambda:i)
        self.assertEqual(c.stats()['entries'],2);self.assertEqual(c.stats()['evicted'],3)
