import json
import sqlite3
import unittest
import threading
from unittest.mock import patch
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from opportunities import OpportunityLog
from prospective_review import epoch_ms,STEP
from prospective_resolver import OutcomeResolver

START=epoch_ms("2026-12-10T00:00:00Z")
class ResolverTests(unittest.TestCase):
    def setUp(self):
        self.tmp=TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/"test.sqlite"
        self.now=START+5*STEP
        OpportunityLog(self.path)
        self.requests=[]
        self.response=[]
        self.resolver=OutcomeResolver(self.path,self.fetch,lambda:self.now/1000)
    def fetch(self,params):
        self.requests.append(params)
        return self.response
    def add(self,id="a",observed=START+1000,ref=100,interval="4h"):
        due=(observed//STEP+4)*STEP-1
        with closing(sqlite3.connect(self.path)) as db,db:
            db.execute("INSERT INTO opportunities VALUES (?,?,?,?,?,?,NULL)",(id,observed,interval,due,ref,json.dumps({})))
        return due
    def candle(self,due,price="102"):
        return [due-STEP+1,price,price,price,price,"1",due,"102",1,"1","50",0]
    def outcomes(self):
        with closing(sqlite3.connect(self.path)) as db:
            return dict(db.execute("SELECT id,outcome_pct FROM opportunities"))
    def test_restart_and_exact_resolution(self):
        due=self.add()
        self.response=[self.candle(due)]
        restarted=OutcomeResolver(self.path,self.fetch,lambda:self.now/1000)
        self.assertEqual(restarted.tick(),1)
        self.assertAlmostEqual(self.outcomes()["a"],2)
        self.assertEqual(self.requests[0]["startTime"],due-STEP+1)
        self.assertEqual(self.requests[0]["endTime"],due)
        self.assertEqual(restarted.tick(),0)
        self.assertEqual(len(self.requests),1)
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute("SELECT due,close FROM prospective_resolution").fetchone(),(due,102))
    def test_gap_missing_stays_null(self):
        first=self.add()
        second=self.add("b",START+STEP+1000)
        self.response=[self.candle(second)]
        self.assertEqual(self.resolver.tick(),1)
        self.assertIsNone(self.outcomes()["a"])
        self.response=[self.candle(first)]
        self.assertEqual(self.resolver.tick(),1)
    def test_no_request_for_future_other_or_old_records(self):
        self.add(observed=START+4*STEP)
        self.add("old",START-STEP)
        self.add("other",interval="1h")
        self.add("no_ref",ref=None)
        self.assertEqual(self.resolver.tick(),0)
        self.assertEqual(self.requests,[])
    def test_network_failure_retry(self):
        due=self.add()
        def fail(params):raise OSError("fixture")
        self.resolver.fetch=fail
        with self.assertRaises(OSError):self.resolver.tick()
        self.assertIsNone(self.outcomes()["a"])
        self.resolver.fetch=self.fetch
        self.response=[self.candle(due)]
        self.assertEqual(self.resolver.tick(),1)
    def test_wrong_candle_rejected(self):
        due=self.add()
        self.response=[self.candle(due+STEP)]
        with self.assertRaisesRegex(ValueError,"unexpected"):
            self.resolver.tick()
        self.assertIsNone(self.outcomes()["a"])

    def test_worker_lifecycle(self):
        entered=threading.Event()
        with patch.object(self.resolver,"tick",side_effect=entered.set):
            self.addCleanup(self.resolver.stop)
            self.resolver.start()
            self.assertTrue(entered.wait(3))
            first=self.resolver.thread
            self.assertTrue(first.is_alive())
            self.resolver.start()
            self.assertIs(self.resolver.thread,first)
            self.resolver.stop()
            self.assertFalse(first.is_alive())
            entered.clear()
            self.resolver.start()
            self.assertTrue(entered.wait(3))
            self.assertIsNot(self.resolver.thread,first)
            self.resolver.stop()
            self.assertFalse(self.resolver.thread.is_alive())
