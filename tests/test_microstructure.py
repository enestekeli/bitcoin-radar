import unittest
from microstructure import MicroTape

class MicroTests(unittest.TestCase):
    def setUp(self):
        self.now=1000.;self.tape=MicroTape(wall=lambda:self.now,mono=lambda:self.now)
    def add(self,t,p=100,q=2,sell=False):
        self.tape.record(dict(T=t,p=str(p),q=str(q),m=sell))
    def test_exact_buckets_and_side(self):
        self.add(999010);self.add(999080,101,1,True);self.add(999300,102)
        r=self.tape.report("100")
        self.assertEqual([b["t"] for b in r["bars"]],[999000,999300])
        self.assertEqual(r["bars"][0],dict(t=999000,o=100,h=101,l=100,c=101,count=2))
        self.assertEqual(r["buy_quote"],404);self.assertEqual(r["sell_quote"],101)
        self.assertEqual(r["footprint"][0]["sell_quote"],101)
        self.assertEqual(r["trades"][0]["t"],999300)
        self.assertEqual(len(self.tape.report("tick")["bars"]),3)
    def test_all_periods(self):
        self.add(999990)
        for period in ("100","250","500","1000"):
            self.assertEqual(self.tape.report(period)["bars"][0]["t"],999990//int(period)*int(period))
        with self.assertRaises(ValueError):self.tape.report("5")
    def test_gap_and_stale_clear(self):
        self.add(1000000);self.now+=6
        self.assertEqual(self.tape.report()["status"],"stale")
        self.tape.reset("trade_gap")
        self.assertEqual(self.tape.report()["trades"],[])
    def test_capacity_and_partial(self):
        self.tape=MicroTape(2,wall=lambda:self.now,mono=lambda:self.now)
        for t in (980000,999900,1000000):self.add(t)
        self.assertFalse(self.tape.report()["full_10s"])
        self.assertEqual(len(self.tape.rows),2)
    def test_full_window_and_future_excluded(self):
        self.add(989000);self.add(999000);self.add(1001000)
        r=self.tape.report()
        self.assertTrue(r["full_10s"]);self.assertEqual(r["buy_quote"],200)
        self.assertEqual(r["trades"][0]["t"],999000)
