import sqlite3,tempfile,unittest
from contextlib import closing
from micro_archive import ArchiveRecorder
from micro_replay import replay

class ArchiveTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.a=ArchiveRecorder(self.tmp.name,reserve_bytes=0)
        self.a.start();self.addCleanup(self.a.close)
        self.assertEqual(self.a.report()["state"],"recording")
        self.i=0
    def put(self,k,p):
        self.i+=1
        self.assertTrue(self.a.submit(k,p,1000000+self.i,self.a.origin+self.i*1000000))
    def trade(self,i):
        self.put("event",dict(e="aggTrade",s="BTCUSDT",a=i,T=1000000+self.i+1,p="100",q="2",m=False))
    def depth(self,u):
        self.put("event",dict(e="depthUpdate",s="BTCUSDT",U=u,u=u,b=[],a=[]))
    def snapshot(self):
        self.put("snapshot",dict(lastUpdateId=1,bids=[["99","1"]],asks=[["101","1"]]))
    def test_capture_and_replay_arrival_order(self):
        self.put("session_begin",{});self.depth(2);self.trade(1);self.snapshot()
        self.depth(3);self.trade(2);self.put("session_end",{"reason":"normal_stop"})
        self.a.close();self.assertEqual(self.a.report()["committed"],7)
        before=self.a.path.read_bytes();trace=[]
        r=replay(self.a.path,on_event=trace.append)
        self.assertTrue(r["clean_end"]);self.assertEqual(r["accepted_trades"],2)
        self.assertEqual(r["depth_updates"],2);self.assertEqual(trace[3]["mid"],100)
        self.assertFalse(trace[2]["book_synchronized"]);self.assertIsNone(trace[-1]["mid"])
        self.assertEqual(before,self.a.path.read_bytes())
        with closing(sqlite3.connect(self.a.path)) as db:
            self.assertEqual(db.execute("PRAGMA integrity_check").fetchone(),("ok",))
    def test_gap_and_new_session(self):
        self.put("session_begin",{});self.snapshot();self.depth(2);self.trade(1)
        self.trade(3);self.trade(4);self.depth(4);self.put("session_end",{})
        self.put("session_begin",{});self.snapshot();self.depth(2);self.trade(9);self.put("session_end",{})
        self.a.close();r=replay(self.a.path)
        self.assertEqual(r["trade_gaps"],1);self.assertEqual(r["book_gaps"],1)
        self.assertEqual(r["sessions"],2);self.assertEqual(r["accepted_trades"],3)
    def test_overflow_marks_prefix_failed(self):
        self.put("session_begin",{});self.a.queue_bytes=1
        # Continue the synthetic receipt clock; mixing it with real monotonic_ns
        # can reject the event before the queue-capacity check on fast hosts.
        self.i+=1
        self.assertFalse(self.a.submit("event",{},1000000+self.i,self.a.origin+self.i*1000000))
        self.a.close()
        report=self.a.report()
        self.assertEqual(report["error"],"queue_overflow")
        self.assertEqual((report["accepted"],report["committed"],report["pending_bytes"]),(1,1,0))
        r=replay(self.a.path);self.assertFalse(r["clean_end"]);self.assertEqual(r["capture_state"],"failed")
        self.assertEqual(r["records"],1)
    def test_backward_receipt_marks_prefix_failed(self):
        self.put("session_begin",{})
        self.assertFalse(self.a.submit("event",{},1000002,self.a.origin+999999))
        self.a.close()
        report=self.a.report()
        self.assertEqual(report["error"],"monotonic_order")
        self.assertEqual((report["accepted"],report["committed"],report["pending_bytes"]),(1,1,0))
        r=replay(self.a.path)
        self.assertFalse(r["clean_end"])
        self.assertEqual(r["capture_state"],"failed")
        self.assertEqual(r["records"],1)

    def test_incomplete_and_invalid_order(self):
        self.put("session_begin",{});self.trade(1);self.a.close()
        self.assertFalse(replay(self.a.path)["clean_end"])
        with closing(sqlite3.connect(self.a.path)) as db,db:
            db.execute("UPDATE events SET mono_ns=-1 WHERE seq=2")
        with self.assertRaisesRegex(ValueError,"sequence"):replay(self.a.path)
    def test_paced_replay(self):
        self.put("session_begin",{});self.put("session_end",{});self.a.close()
        delays=[];replay(self.a.path,1,sleep=delays.append,clock=lambda:0)
        self.assertEqual(delays,[.001])
