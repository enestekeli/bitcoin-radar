import unittest
from tradeflow import TradeFlow, FlowGap

def event(i,t, maker=False,price='100',qty='2'):
    return dict(e='aggTrade',s='BTCUSDT',a=i,T=int(t*1000),m=maker,p=price,q=qty)

class FlowTests(unittest.TestCase):
    def setUp(self):
        self.now=1000;self.f=TradeFlow(clock=lambda:self.now)
    def test_taker_side(self):
        self.f.apply(event(1,1000));self.f.apply(event(2,1000,True,qty='1'))
        w=self.f.metrics()['windows']['15']
        self.assertEqual(w['delta_quote'],100);self.assertEqual(w['buy_quote'],200);self.assertFalse(w['complete'])
    def test_gap(self):
        self.f.apply(event(1,1000))
        with self.assertRaises(FlowGap):self.f.apply(event(3,1000))
        self.assertIsNone(self.f.metrics())
    def test_duplicate(self):
        self.f.apply(event(1,1000));self.assertFalse(self.f.apply(event(1,1000)))
        self.assertEqual(self.f.metrics()['windows']['15']['count'],1)
    def test_stale(self):
        self.f.apply(event(1,1000));self.now+=6;self.assertIsNone(self.f.metrics())
    def test_window(self):
        self.f.apply(event(1,1000));self.now+=16;self.f.apply(event(2,1016,True))
        w=self.f.metrics()['windows']['15'];self.assertTrue(w['complete']);self.assertEqual(w['delta_quote'],-200)
    def test_bad_trade(self):
        with self.assertRaises(FlowGap):self.f.apply(event(1,1000,qty='NaN'))
    def test_capacity(self):
        f=TradeFlow(max_trades=1,clock=lambda:self.now);f.apply(event(1,1000))
        with self.assertRaises(FlowGap):f.apply(event(2,1000))
    def test_future_trade(self):
        with self.assertRaises(FlowGap):self.f.apply(event(1,1010))

class CumulativeTests(unittest.TestCase):
    def test_session_delta(self):
        from tradeflow import TradeFlow
        now=1800000000
        f=TradeFlow(clock=lambda:now)
        e=dict(e='aggTrade',s='BTCUSDT',a=1,T=now*1000,p='100',q='2',m=False)
        f.apply(e);f.apply(dict(e,a=2,q='1',m=True))
        x=f.metrics()['cumulative'];self.assertEqual(x['quote'],100);self.assertEqual(x['base'],1);self.assertEqual(x['count'],2)
        f.reset();self.assertIsNone(f.metrics())
