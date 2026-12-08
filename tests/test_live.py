import unittest
from live import LiveMarket

class LiveTests(unittest.TestCase):
    def setUp(self):
        self.m=LiveMarket(lambda:None)
    def test_initial(self):
        self.assertIsNone(self.m.report()['book'])
    def test_publish_and_invalidate(self):
        self.m.book.load_snapshot(dict(lastUpdateId=1,bids=[['99.9','3'],['99','1']],asks=[['100.1','1'],['101','1']]))
        self.m.book.apply(dict(e='depthUpdate',s='BTCUSDT',U=2,u=2,b=[],a=[]))
        self.m.publish();self.assertEqual(self.m.report()['status'],'live');self.assertEqual(self.m.report()['book']['last_update_id'],2)
        self.m.invalidate('reconnecting');self.assertIsNone(self.m.report()['book'])
    def test_cached_stale(self):
        self.m.book.load_snapshot(dict(lastUpdateId=1,bids=[['99','1']],asks=[['101','1']]))
        self.m.book.apply(dict(e='depthUpdate',s='BTCUSDT',U=2,u=2,b=[],a=[]))
        self.m.publish();self.m.published_at-=3
        self.assertEqual(self.m.report()['status'],'stale');self.assertIsNone(self.m.report()['book'])
