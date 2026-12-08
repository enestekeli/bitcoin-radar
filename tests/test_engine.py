import unittest
from engine import *
from sources import classify
class EngineTests(unittest.TestCase):
    def test_ema(self):self.assertEqual(ema([1,2,3,4],3),[None,None,2,3])
    def test_rsi_flat(self):self.assertEqual(rsi([10]*30)[-1],50)
    def test_rsi_up(self):self.assertEqual(rsi(list(range(30)))[-1],100)
    def test_open_candle_excluded(self):
        row=[0,'1','2','1','2','4',59999,'8',2,'2','4',0]
        self.assertEqual(parse_klines([row],59999),[])
        self.assertEqual(len(parse_klines([row],60000)),1)
    def test_depth(self):
        x=depth_metrics({'bids':[['99.9','3'],['99','1']],'asks':[['100.1','1'],['101','1']]})
        self.assertGreater(x['imbalance'],0)
    def test_partial_depth(self):
        x=depth_metrics({'bids':[['99.9','3']],'asks':[['100.1','1']]})
        self.assertFalse(x['band_covered']);self.assertIsNone(x['imbalance'])
    def test_crossed(self):
        with self.assertRaises(ValueError):depth_metrics({'bids':[['101','1']],'asks':[['100','1']]})
    def test_analyze(self):
        rows=[dict(t=i*60000,end=(i+1)*60000-1,o=100+i,h=102+i,l=99+i,c=101+i,v=10,q=100,b=60) for i in range(250)]
        f=analyze(rows,'1m',250*60000);self.assertEqual(f['direction'],'bullish');self.assertEqual(f['relative_volume'],1);self.assertEqual(f['taker_buy_share'],.6)
        self.assertEqual(f['rolling_vwap_20'],10);self.assertEqual(f['quote_delta_10'],200)
        with self.assertRaises(ValueError):analyze(rows,'1m',300*60000)
        with self.assertRaises(ValueError):analyze(rows[:100]+rows[101:],'1m',250*60000)
        with self.assertRaises(ValueError):analyze(rows,'1m',249*60000)
    def test_select(self):
        f=dict(interval='5m',trend_strength=2,relative_volume=1,atr_pct=.1)
        self.assertEqual(choose_frame([f],'day'),f)
    def test_auto_order_independent(self):
        a=dict(interval='1m',trend_strength=2,relative_volume=1,atr_pct=.1)
        b=dict(a,interval='5m')
        self.assertEqual(choose_frame([a,b],'auto'),choose_frame([b,a],'auto'))
    def test_missing_risk(self):
        f=dict(interval='5m',direction='bullish',atr_pct=.1,rsi=50,relative_volume=1)
        self.assertEqual(risk_report(f,[f],None,[],[])['level'],'incomplete')
    def test_news(self):self.assertEqual(classify('Fed rate hike')[0],'high')
if __name__=='__main__':unittest.main()
