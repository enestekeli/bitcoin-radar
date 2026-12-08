import unittest
from derivatives import parse
class FuturesTests(unittest.TestCase):
    def test_parse(self):
        p=dict(symbol='BTCUSDT',markPrice='101',indexPrice='100',lastFundingRate='.0001',nextFundingTime=100000,time=1000)
        o=dict(symbol='BTCUSDT',openInterest='10',time=1000)
        x=parse(p,o,1000)
        self.assertAlmostEqual(x['basis_bps'],100);self.assertEqual(x['open_interest_notional_estimate'],1010)
        with self.assertRaises(ValueError):parse(p,o,200000)
        with self.assertRaises(ValueError):parse(p,dict(o,symbol='ETHUSDT'),1000)
