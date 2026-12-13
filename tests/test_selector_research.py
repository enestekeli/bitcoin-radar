import unittest
from unittest.mock import patch
from engine import MODES,INTERVALS
from selector_research import Selector,aggregate,protocol,START,END,ms,evaluate,MINUTE,STRIDE,FORWARD

def rows(start,step,n):
    return [dict(t=start+i*step,end=start+(i+1)*step-1,o=100,h=101,l=99,c=100,v=1,q=100,b=50) for i in range(n)]

def series(t):
    return {i:rows(t//(INTERVALS[i]*1000)*(INTERVALS[i]*1000)-251*INTERVALS[i]*1000,INTERVALS[i]*1000,255) for i in MODES["auto"]}

class SelectorResearchTests(unittest.TestCase):
    def test_aggregate_exact_and_gap(self):
        r=rows(0,MINUTE,15)
        self.assertEqual(aggregate(r,"1m","5m")[0]["v"],5)
        with self.assertRaises(ValueError):aggregate(r[:-1],"1m","5m")
    def test_future_mutation_cannot_change_rank(self):
        t=ms(START);s=series(t);f,r=Selector(s).at(t)
        for v in s.values():
            for x in v:
                if x["end"]>=t:x["c"]=10000
        f2,r2=Selector(s).at(t)
        self.assertEqual(r,r2);self.assertEqual(f,f2)
    def test_missing_context_rejected(self):
        t=ms(START);s=series(t);del s["1d"]
        with self.assertRaises(ValueError):Selector(s)
    def test_development_bound(self):
        p,_=protocol();self.assertEqual(p["end"],"2024-12-01")
        with self.assertRaises(ValueError):evaluate({},ms(START),ms(END)+STRIDE)
    def test_common_forward_horizon_and_dedup(self):
        t=ms(START);s=series(t);s["1m"]=rows(t-251*MINUTE,MINUTE,400)
        def fake(rows,i,now):
            return dict(interval=i,last_close_ms=rows[-1]["end"],direction="bullish",
                trend_strength=3 if i=="1h" else 1,relative_volume=1,atr_pct=1,
                strategy_signals=dict(adaptive=dict(entry=True,strategy="trend")))
        with patch("selector_research.analyze",side_effect=fake):
            r=evaluate(s,t,t+FORWARD+STRIDE)
        self.assertEqual(r["valid_points"],2);self.assertEqual(r["selection_counts"],{"1h":2})
        self.assertEqual(r["groups"][0]["unique_candidates"],1)
        self.assertEqual(r["groups"][1]["unique_candidates"],2)
        self.assertLess(r["groups"][0]["mean_net_pct"],0)
