import unittest
from decimal import Decimal
from types import SimpleNamespace
from micro_regime import Regime,NS,REGIMES
from micro_markout import MarkoutStudy
def book(mid):
    p=Decimal(str(mid));b=p-Decimal(".01");a=p+Decimal(".01")
    return SimpleNamespace(synchronized=True,bids={b:Decimal(1)},asks={a:Decimal(1)},bid_boundary=b-1,ask_boundary=a+1)
def patterns():
    return dict(absorption_status="evaluated",sweep_status="insufficient",candidates=[dict(kind="sell_absorption")])
def pick(rows):
    return next(g for g in rows if g["kind"]=="sell_absorption" and g["scenario"]=="reference" and g["horizon_seconds"]==1)

class RegimeTests(unittest.TestCase):
    def test_four_regimes(self):
        for slope,expected in ((.02,"up"),(-.02,"down"),(0,"range"),(.1,"high_volatility")):
            r=Regime()
            for i in range(60):r.observe(i*NS,100+i*slope/10)
            self.assertEqual(r.classify(60*NS),expected)
    def test_unknown_gap_and_current_excluded(self):
        r=Regime()
        for i in range(60):
            if i!=30:r.observe(i*NS,100)
        self.assertEqual(r.classify(60*NS),"unknown")
        r.reset()
        for i in range(60):r.observe(i*NS,100)
        r.observe(60*NS,200)
        self.assertEqual(r.classify(60*NS),"range")
        r.reset();self.assertEqual(r.classify(60*NS),"unknown")
    def test_partition_accounting(self):
        s=MarkoutStudy(controls=True,regimes=True)
        for i in range(61):s.depth(i*NS,book(100))
        s.sample(60*NS,patterns(),{})
        s.depth(60*NS+500000000,book(100))
        s.depth(61*NS,book(100));s.depth(61*NS+500000000,book(200))
        s.reset("session_end")
        r=s.report();base=pick(r["groups"])
        parts=[pick(r["regimes"]["groups"][k]["groups"]) for k in REGIMES]
        self.assertEqual(sum(p["resolved"] for p in parts),base["resolved"])
        self.assertEqual(sum(p["candidates"] for p in parts),base["candidates"])
        self.assertEqual(pick(r["regimes"]["groups"]["range"]["groups"])["resolved"],1)
    def test_missing_tag_preserved(self):
        s=MarkoutStudy(regimes=True);s.sample(0,patterns(),{})
        r=s.report()
        self.assertEqual(pick(r["regimes"]["groups"]["unknown"]["groups"])["missing"],{"missing_signal_quote":1})
