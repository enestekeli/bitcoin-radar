import unittest,tempfile
from decimal import Decimal
from types import SimpleNamespace
from micro_markout import MarkoutStudy,NS
from micro_archive import ArchiveRecorder
from micro_replay import replay

def book(bid=100,ask=101,size=1):
    b,a=Decimal(str(bid)),Decimal(str(ask));q=Decimal(str(size))
    return SimpleNamespace(synchronized=True,bids={b:q},asks={a:q},bid_boundary=b-1,ask_boundary=a+1)
def pattern(on=False,valid=True):
    return dict(absorption_status="evaluated" if valid else "insufficient",
                sweep_status="insufficient",candidates=[dict(kind="sell_absorption")] if on else [])
def pick(report,section="groups"):
    rows=report["groups"] if section=="groups" else report["control"][section]
    return next(x for x in rows if x["kind"]=="sell_absorption" and x["scenario"]=="reference" and x["horizon_seconds"]==1)

class ControlTests(unittest.TestCase):
    def test_control_absence_only_and_fixed_slots(self):
        s=MarkoutStudy(controls=True)
        s.sample(0,pattern(True),{})
        s.sample(NS,pattern(False,False),{})
        self.assertEqual(pick(s.report(),"groups")["candidates"],1)
        self.assertEqual(pick(s.report(),"comparisons")["matched_blocks"],0)
        s.sample(2*NS,pattern(),{});s.sample(3*NS,pattern(),{})
        s.reset("trade_gap");s.sample(4*NS,pattern(),{})
        s.sample(20*NS,pattern(),{})
        g=next(x for x in s.report()["control"]["groups"] if x["kind"]=="sell_absorption" and x["scenario"]=="reference" and x["horizon_seconds"]==1)
        self.assertEqual(g["candidates"],2)
        self.assertEqual(g["missing"],{"missing_signal_quote":2})
    def test_same_block_difference(self):
        s=MarkoutStudy(controls=True)
        s.depth(0,book());s.sample(0,pattern(),{})
        s.depth(NS//2,book());s.depth(NS,book());s.depth(NS*3//2,book())
        for i in range(2,21):s.depth(i*NS,book())
        s.sample(20*NS,pattern(True),{})
        s.depth(20*NS+NS//2,book());s.depth(21*NS,book());s.depth(21*NS+NS//2,book(110,111))
        g=pick(s.report(),"comparisons")
        self.assertEqual(g["matched_blocks"],1)
        self.assertEqual(g["candidate_resolved_in_blocks"],1)
        self.assertEqual(g["control_resolved_in_blocks"],1)
        self.assertGreater(g["mean_net_difference_bps"],0)
    def test_different_blocks_do_not_match(self):
        s=MarkoutStudy(controls=True)
        s.depth(0,book());s.sample(0,pattern(),{})
        s.depth(NS//2,book());s.depth(NS,book());s.depth(NS*3//2,book())
        s.reset("session_end")
        s.depth(300*NS,book());s.sample(300*NS,pattern(True),{})
        s.depth(300*NS+NS//2,book());s.depth(301*NS,book());s.depth(301*NS+NS//2,book())
        g=pick(s.report(),"comparisons")
        self.assertEqual(g["matched_blocks"],0);self.assertIsNone(g["mean_net_difference_bps"])
    def test_controls_default_off(self):
        s=MarkoutStudy()
        s.sample(0,pattern(),{})
        self.assertNotIn("control",s.report())
        self.assertEqual(len(s.report()["groups"]),54)
    def test_unfinished_closed_archive_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            a=ArchiveRecorder(d,reserve_bytes=0);a.start()
            a.submit("session_begin",{});a.close()
            with self.assertRaisesRegex(ValueError,"boundaries"):
                replay(a.path,study=MarkoutStudy(controls=True))
    def test_quality_wall_backstep_and_gap(self):
        with tempfile.TemporaryDirectory() as d:
            a=ArchiveRecorder(d,reserve_bytes=0);a.start()
            a.submit("session_begin",{},1000,a.origin)
            a.submit("session_end",{},900,a.origin+2*NS);a.close()
            q=replay(a.path)["capture_quality"]
            self.assertEqual(q["wall_backsteps"],1)
            self.assertEqual(q["arrival_gaps_over_1s"],1)
            self.assertEqual(q["largest_arrival_gap_ms"],2000)
