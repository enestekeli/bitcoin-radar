import json
import sqlite3
from contextlib import closing
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from prospective_review import summarize, review_database, epoch_ms, STEP, protocol

START=epoch_ms("2026-12-10T00:00:00Z")
END=epoch_ms("2027-03-10T00:00:00Z")
def row(id="a",observed=START+1000,close=START-1,interval="4h",strategy="trend",ref=100,outcome=1,version="v1",decision="shadow_only"):
    return (id,observed,interval,(observed//STEP+4)*STEP-1,ref,
            json.dumps(dict(signal_close_ms=close,strategy=strategy,decision=decision,reason="test",version=version)),outcome)

class ProspectiveReviewTests(unittest.TestCase):
    def test_before_start_and_wrong_interval(self):
        r=summarize([row(),row("old",START-1000,START-STEP-1),row("other",interval="1h")],START-1)
        self.assertEqual(r["status"],"not_started")
        self.assertEqual(r["unique_candidates"],0)
    def test_first_record_immutable_across_versions_and_decisions(self):
        r=summarize([row("later",START+2000,version="v2",decision="virtual_fill"),row(ref=None,outcome=None)],START+5*STEP)
        self.assertEqual(r["unique_candidates"],1)
        self.assertEqual(r["duplicate_decisions"],1)
        self.assertEqual(r["no_reference"],1)
        self.assertEqual(r["resolved"],0)
        self.assertEqual(r["versions"],{"v1":1})
    def test_pending_not_counted_as_failure(self):
        r=summarize([row()],START+STEP)
        self.assertEqual(r["pending"],1)
        self.assertIsNone(r["resolution_fraction"])
    def test_missing_and_resolved_separate(self):
        r=summarize([row(),row("b",START+STEP+1000,START+STEP-1,outcome=None)],START+6*STEP)
        self.assertEqual(r["resolved"],1)
        self.assertEqual(r["missing_outcome"],1)
        self.assertEqual(r["resolution_fraction"],.5)
    def test_end_gate_never_promotes(self):
        rows=[row(str(i),START+i*STEP+1000,START+i*STEP-1) for i in range(100)]
        self.assertEqual(summarize(rows,END)["status"],"collecting")
        r=summarize(rows,END+4*STEP)
        self.assertEqual(r["status"],"descriptive_review_ready")
        self.assertFalse(r["promotion_authorized"])
        self.assertEqual(summarize(rows[:99],END+4*STEP)["status"],"insufficient_coverage")
    def test_read_only_database(self):
        with TemporaryDirectory() as d:
            path=Path(d)/"test.sqlite"
            with closing(sqlite3.connect(path)) as db,db:
                db.execute("CREATE TABLE opportunities (id,observed,interval,due,reference,payload,outcome_pct)")
                db.execute("INSERT INTO opportunities VALUES (?,?,?,?,?,?,?)",row())
            before=path.read_bytes()
            self.assertEqual(review_database(path,START+5*STEP)["resolved"],1)
            self.assertEqual(path.read_bytes(),before)
            with self.assertRaises(FileNotFoundError):
                review_database(Path(d)/"missing.sqlite",START)
