import unittest
from decimal import Decimal as D
from flow_context import divergence,futures_context
NOW=1800000000000
class FlowContextTests(unittest.TestCase):
    def test_up_sell(self):
        r=[(i,D(100)+D(i)/100,D(100),True) for i in range(30)]
        self.assertEqual(divergence(r,True)['kind'],'price_up_sell_pressure')
    def test_down_buy(self):
        r=[(i,D(100)-D(i)/100,D(100),False) for i in range(30)]
        self.assertEqual(divergence(r,True)['kind'],'price_down_buy_pressure')
    def test_warmup(self):self.assertEqual(divergence([],False)['status'],'insufficient')
    def test_futures(self):
        a=[dict(t=NOW-(3-i)*300000,qty=100+i,notional=(100+i)*(100+i)) for i in range(4)]
        r=futures_context(dict(as_of_ms=NOW,points=a),dict(as_of_ms=NOW,last_funding_rate=.001),NOW)
        self.assertEqual(r['regime'],'up_expanding');self.assertAlmostEqual(r['oi_change_pct'],3)
    def test_stale(self):
        self.assertEqual(futures_context(dict(as_of_ms=0),dict(as_of_ms=NOW),NOW)['status'],'stale')
