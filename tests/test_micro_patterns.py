import unittest,tempfile
from micro_patterns import evaluate
from microstructure import MicroTape
from micro_archive import ArchiveRecorder
from micro_replay import replay

NOW=1000000
def row(t,p=50000,side="sell",q=.1):
    return (t,p,q,p*q,side)
def window(start,price=50000,side="sell",count=25):
    return [row(start+i*380,price,side) for i in range(count)]
def kinds(r):return {c["kind"] for c in r["candidates"]}

class PatternTests(unittest.TestCase):
    def test_sell_and_buy_absorption(self):
        for side in ("sell","buy"):
            r=evaluate([row(NOW-11000)]+window(NOW-10000,side=side),NOW)
            self.assertIn(side+"_absorption",kinds(r))
            self.assertEqual(r["sweep_status"],"insufficient")
    def test_momentum_not_absorption(self):
        rows=[row(NOW-11000)]+[row(NOW-10000+i*380,50000-i*3) for i in range(25)]
        self.assertNotIn("sell_absorption",kinds(evaluate(rows,NOW)))
    def test_partial_stale_and_low_volume(self):
        self.assertEqual(evaluate(window(NOW-9000),NOW)["absorption_status"],"insufficient")
        self.assertEqual(evaluate(window(NOW-16000),NOW)["absorption_status"],"insufficient")
        rows=[row(NOW-11000)]+[row(NOW-10000+i*380,q=.001) for i in range(25)]
        self.assertEqual(kinds(evaluate(rows,NOW)),set())
    def test_sweep_reclaim_both_sides(self):
        prior=[row(NOW-21000)]+[row(NOW-20000+i*380,49990 if i%2 else 50010) for i in range(25)]
        for side,extreme,kind in (("sell",49970,"down_sweep_reclaim"),("buy",50030,"up_sweep_reclaim")):
            current=[row(NOW-10000+i*380,extreme if 5<=i<=12 else 50000,side) for i in range(25)]
            self.assertIn(kind,kinds(evaluate(prior+current,NOW)))
            current=[row(NOW-10000+i*380,extreme if i>=5 else 50000,side) for i in range(25)]
            self.assertNotIn(kind,kinds(evaluate(prior+current,NOW)))
    def test_future_print_not_used(self):
        rows=[row(NOW-11000)]+window(NOW-10000)
        self.assertEqual(evaluate(rows,NOW),evaluate(rows+[row(NOW,80000,"buy")],NOW))
    def test_reset_requires_new_coverage(self):
        tape=MicroTape(wall=lambda:NOW/1000,mono=lambda:1)
        for t,p,q,_,side in [row(NOW-11000)]+window(NOW-10000):
            tape.record(dict(T=t,p=str(p),q=str(q),m=side=="sell"))
        self.assertIn("sell_absorption",kinds(tape.patterns()))
        tape.reset("trade_gap")
        self.assertEqual(tape.patterns()["absorption_status"],"insufficient")
    def test_archive_observation_counts(self):
        with tempfile.TemporaryDirectory() as d:
            a=ArchiveRecorder(d,reserve_bytes=0);a.start()
            try:
                a.submit("session_begin",{},NOW-12000,a.origin)
                for i in range(49):
                    t=NOW-12000+i*250
                    e=dict(e="aggTrade",s="BTCUSDT",a=i,T=t,p="50000",q=".1",m=True)
                    self.assertTrue(a.submit("event",e,t,a.origin+(i+1)*250000000))
                a.submit("session_end",{},NOW+1,a.origin+13000000000)
            finally:a.close()
            r=replay(a.path,patterns=True)
            self.assertTrue(r["clean_end"])
            self.assertGreater(r["patterns"]["candidate_samples"].get("sell_absorption",0),0)
            self.assertEqual(r["accepted_trades"],49)
