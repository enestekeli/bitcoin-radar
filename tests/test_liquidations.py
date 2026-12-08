import unittest
from liquidations import LiquidationWindow
class LiqTests(unittest.TestCase):
    def setUp(self):
        self.now=1000;self.w=LiquidationWindow(lambda:self.now)
    def beat(self):self.w.apply(dict(e='markPriceUpdate',s='BTCUSDT',E=int(self.now*1000)))
    def event(self):return dict(e='forceOrder',o=dict(s='BTCUSDT',S='SELL',T=int(self.now*1000),z='2',ap='100',q='2',p='100'))
    def test_heartbeat(self):
        self.assertEqual(self.w.report()['status'],'unavailable');self.beat();self.assertEqual(self.w.report()['status'],'sampled')
    def test_sample(self):
        self.beat();self.w.apply(self.event());self.w.apply(self.event())
        r=self.w.report()['windows']['60'];self.assertEqual(r['observed_sell_quote'],200);self.assertEqual(r['notifications'],1)
    def test_stale(self):
        self.beat();self.now+=6;self.assertEqual(self.w.report()['status'],'unavailable')
    def test_reset(self):
        self.beat();self.w.apply(self.event());self.w.reset();self.beat()
        self.assertEqual(self.w.report()['windows']['60']['notifications'],0)
    def test_wrong_symbol(self):
        e=self.event();e['o']['s']='ETHUSDT'
        with self.assertRaises(ValueError):self.w.apply(e)
