import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from prospective_coverage import CoverageLog,coverage_report
from prospective_review import epoch_ms,STEP,review_database
from opportunities import OpportunityLog

START=epoch_ms("2026-12-10T00:00:00Z")
END=epoch_ms("2027-03-10T00:00:00Z")

class CoverageTests(unittest.TestCase):
    def setUp(self):
        self.tmp=TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/"test.sqlite"
        self.now=START+1000
        OpportunityLog(self.path)
        self.log=CoverageLog(self.path,lambda:self.now/1000)
    def result(self,selected="4h",candidate=False,stale=False):
        f=dict(interval="4h",last_close_ms=self.now//STEP*STEP-1-(STEP if stale else 0),
               strategy_signals={"adaptive":{"entry":candidate,"strategy":"trend"}})
        return dict(analysis={"version":"test"},frames=[f],selected=f if selected=="4h" else {"interval":selected})
    def report(self,now):
        with closing(sqlite3.connect(self.path)) as db:
            return coverage_report(db,START,END,now)
    def test_distinct_slot_categories(self):
        self.log.record({})
        self.now+=STEP
        self.log.record(self.result(stale=True))
        self.now+=STEP
        self.log.record(self.result("1h"))
        self.log.record(self.result("1h"))
        self.now+=STEP
        self.log.record(self.result())
        self.now+=STEP
        self.log.record(self.result(candidate=True))
        r=self.report(START+6*STEP)
        self.assertEqual((r["expected_complete_slots"],r["observed_slots"],r["unobserved_slots"]),(6,5,1))
        self.assertEqual((r["failed_only_slots"],r["successful_without_4h_slots"],r["available_but_not_selected_slots"]),(1,1,1))
        self.assertEqual((r["selected_without_candidate_slots"],r["candidate_slots"]),(1,1))
    def test_partial_and_outside_excluded(self):
        self.log.record(self.result())
        self.assertEqual(self.report(self.now)["expected_complete_slots"],0)
        self.now=END
        self.assertFalse(self.log.record(self.result()))
        self.now=START-1
        self.assertFalse(self.log.record(self.result()))
        self.assertEqual(self.report(END)["observed_slots"],1)
    def test_failure_then_recovery_in_slot(self):
        self.log.record({})
        self.log.record(self.result(candidate=True))
        r=review_database(self.path,START+STEP)["coverage"]
        self.assertEqual(r["observed_slots"],1)
        self.assertEqual(r["failed_only_slots"],0)
        self.assertEqual(r["candidate_slots"],1)
    def test_legacy_missing_table(self):
        with closing(sqlite3.connect(":memory:")) as db:
            r=coverage_report(db,START,END,START+STEP)
            self.assertEqual(r["status"],"unavailable")
            self.assertIsNone(r["observed_slots"])
