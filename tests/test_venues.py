import unittest
from venues import collect,quote
NOW=1800000000000
def get(url,p):
    if 'okx' in url:return {'code':'0','data':[dict(instId='BTC-USDT',instType='SPOT',bidPx='100',askPx='101',ts=NOW)]}
    if 'bybit' in url:return {'retCode':0,'time':NOW,'result':{'category':'spot','list':[dict(symbol='BTCUSDT',bid1Price='101',ask1Price='102')]}}
    return dict(symbol='BTCUSDT',bidPrice='100',askPrice='101')
class VenueTests(unittest.TestCase):
    def test_all(self):
        x=collect(get,lambda:NOW);self.assertEqual(len(x['quotes']),3);self.assertGreater(x['dispersion_bps'],0)
        self.assertEqual(next(q for q in x['quotes'] if q['venue']=='Bybit')['timestamp_quality'],'receipt_only')
    def test_partial(self):
        def bad(url,p):
            if 'okx' in url:raise OSError()
            return get(url,p)
        x=collect(bad,lambda:NOW);self.assertEqual(len(x['quotes']),2);self.assertIn('OKX',x['errors'])
    def test_stale(self):
        with self.assertRaises(ValueError):quote('x',100,101,NOW-6000,NOW)
    def test_crossed(self):
        with self.assertRaises(ValueError):quote('x',101,100,None,NOW)
