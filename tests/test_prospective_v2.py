import tempfile,unittest
from pathlib import Path
from decimal import Decimal
from engine import PREFERRED,frame_rank,choose_frame,INTERVALS
from prospective_v2 import AuditV2,review,START,END,ALLOWED
from paper_limits import Limits
from unittest.mock import Mock
def top(live):
    return {},Decimal("49999"),Decimal(1),Decimal("50000"),Decimal(1)
def report(now,i="5m",entry=True):
    step=INTERVALS[i]*1000
    f=dict(interval=i,last_close_ms=now//step*step-1,price=50000,atr=500,
           trend_strength=2,relative_volume=2,atr_pct=1,direction="bullish",
           strategy_signals=dict(adaptive=dict(entry=entry,strategy="trend")))
    return dict(mode="auto",selected=choose_frame([f],"auto"),selection=frame_rank([f],"auto"),
        analysis=dict(as_of_ms=now,assessment="reviewable",technical_bias="bullish",risk=dict(level="low")))
class V2Tests(unittest.TestCase):
    def test_auto_path_all_preferred_frames(self):
        with tempfile.TemporaryDirectory() as d:
            now=[START+1000];path=Path(d)/"v2.sqlite3"
            a=AuditV2(path,Mock(),top,clock=lambda:now[0]/1000)
            self.assertEqual(tuple(PREFERRED["auto"]),ALLOWED)
            for i in ALLOWED:self.assertTrue(a.record(report(now[0],i),{}))
            self.assertEqual(review(path,now[0])["unique_candidates"],6)
            self.assertFalse(a.record(report(now[0],"5m"),{}))
            self.assertEqual(review(path,now[0])["coverage"]["polls"],7)
    def test_no_signal_and_blocked_candidate(self):
        with tempfile.TemporaryDirectory() as d:
            now=[START+1000];path=Path(d)/"v2.sqlite3"
            a=AuditV2(path,Mock(),top,clock=lambda:now[0]/1000)
            a.record(report(now[0],"1m",False),{})
            r=report(now[0],"5m");r["analysis"]["blockers"]=["news"]
            a.record(r,{})
            v=review(path,now[0]);self.assertEqual(v["selected_candles"],2)
            self.assertEqual(v["unique_candidates"],1)
            self.assertEqual(v["decisions"],[dict(reason="entry gates not met",count=1)])
    def test_no_backfill_and_exact_close(self):
        with tempfile.TemporaryDirectory() as d:
            now=[START-1];a=AuditV2(Path(d)/"v2.sqlite3",Mock(),top,clock=lambda:now[0]/1000)
            self.assertFalse(a.record({},{}));now[0]=START+1000
            r=report(now[0]);r["selected"]["last_close_ms"]-=300000
            self.assertFalse(a.record(r,{}))
            self.assertFalse(a.record(dict(report(now[0]),mode="swing"),{}))
            now[0]=END;self.assertFalse(a.record(report(now[0]),{}))
    def test_resolution_exact_future_close(self):
        with tempfile.TemporaryDirectory() as d:
            now=[START+1000];path=Path(d)/"v2.sqlite3"
            def fetch(p):
                t=p["startTime"];end=p["endTime"]
                return [[t,"50000","51000","49900","50500","1",end,"50500",1,".5","25250","0"]]
            a=AuditV2(path,fetch,top,clock=lambda:now[0]/1000)
            a.record(report(now[0],"1m"),{})
            self.assertEqual(a.tick(),0);now[0]=START+240000
            self.assertEqual(a.tick(),1);v=review(path,now[0]);self.assertEqual(v["resolved"],1)
            self.assertEqual(v["gate_cohorts"][0]["resolved"],1)
            self.assertGreater(v["gate_cohorts"][0]["mean_forward_pct"],0)
    def test_missing_reference_not_fabricated(self):
        with tempfile.TemporaryDirectory() as d:
            now=[START+1000];path=Path(d)/"v2.sqlite3"
            fetch=Mock();a=AuditV2(path,fetch,Mock(side_effect=ValueError("stale")),clock=lambda:now[0]/1000)
            a.record(report(now[0],"1m"),{});now[0]=START+240000
            self.assertEqual(a.tick(),0);fetch.assert_not_called()
            self.assertEqual(review(path,now[0])["no_reference"],1)
