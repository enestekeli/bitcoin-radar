import unittest
from orderbook import OrderBook, ResyncRequired

def event(first,last,b=(),a=(),symbol='BTCUSDT'):
    return dict(e='depthUpdate',s=symbol,U=first,u=last,b=b,a=a)

class OrderBookTests(unittest.TestCase):
    def setUp(self):
        self.now=100
        self.book=OrderBook(clock=lambda:self.now)
        self.book.load_snapshot(dict(lastUpdateId=10,bids=[['99.9','3'],['99','1']],asks=[['100.1','1'],['101','1']]))

    def test_snapshot_not_live(self):
        with self.assertRaises(ResyncRequired):self.book.metrics()

    def test_old_event_ignored(self):
        self.assertFalse(self.book.apply(event(8,10)))
        self.assertFalse(self.book.synchronized)

    def test_bridge(self):
        self.assertTrue(self.book.apply(event(9,12)))
        self.assertEqual(self.book.metrics()['last_update_id'],12)
        self.assertTrue(self.book.metrics()['band_covered'])
        self.assertGreater(self.book.metrics()['imbalance'],0)

    def test_delete_and_replace(self):
        self.book.apply(event(11,11,b=[['99.9','0'],['99.8','2']]))
        self.assertEqual(str(max(self.book.bids)),'99.8')
        self.book.apply(event(12,12,b=[['99.8','4']]))
        self.assertEqual(self.book.bids[max(self.book.bids)],4)

    def test_gap_invalidates(self):
        with self.assertRaises(ResyncRequired):self.book.apply(event(12,13))
        self.assertIsNone(self.book.last_id)
        with self.assertRaises(ResyncRequired):self.book.metrics()

    def test_cross_invalidates(self):
        with self.assertRaises(ResyncRequired):self.book.apply(event(11,11,b=[['102','1']]))
        self.assertFalse(self.book.synchronized)

    def test_wrong_symbol(self):
        with self.assertRaises(ResyncRequired):self.book.apply(event(11,11,symbol='ETHUSDT'))

    def test_stale(self):
        self.book.apply(event(11,11));self.now+=3
        with self.assertRaises(ResyncRequired):self.book.metrics()

    def test_snapshot_coverage(self):
        self.book.apply(event(11,11))
        self.assertIsNone(self.book.metrics(band_bps=200)['imbalance'])

    def test_duplicate_does_not_refresh(self):
        self.book.apply(event(11,11));self.now+=3
        self.assertFalse(self.book.apply(event(11,11)))
        with self.assertRaises(ResyncRequired):self.book.metrics()

    def test_invalid_quantity(self):
        with self.assertRaises(ResyncRequired):self.book.apply(event(11,11,a=[['100.1','NaN']]))

    def test_reconnect_requires_bridge(self):
        self.book.apply(event(11,11));self.book.reset()
        with self.assertRaises(ResyncRequired):self.book.metrics()
