import tempfile,unittest
from micro_archive import ArchiveRecorder
from micro_replay import replay
from micro_markout import MarkoutStudy

class ReplayAuditTests(unittest.TestCase):
    def test_trade_gap_resamples_same_second(self):
        with tempfile.TemporaryDirectory() as d:
            a=ArchiveRecorder(d,reserve_bytes=0);a.start()
            try:
                a.submit("session_begin",{},1000000,a.origin)
                for i,uid in enumerate((1,3,4)):
                    t=1000000+i*10
                    a.submit("event",dict(e="aggTrade",s="BTCUSDT",a=uid,T=t,p="50000",q=".1",m=True),t,a.origin+i*10000000)
                a.submit("session_end",{},1000040,a.origin+40000000)
            finally:a.close()
            r=replay(a.path,patterns=True)
            self.assertEqual(r["trade_gaps"],1)
            self.assertEqual(r["patterns"]["samples"]["samples"],2)
    def test_backstep_raw_replay_but_not_study(self):
        with tempfile.TemporaryDirectory() as d:
            a=ArchiveRecorder(d,reserve_bytes=0);a.start()
            a.submit("session_begin",{},1000,a.origin)
            a.submit("session_end",{},900,a.origin+1000000);a.close()
            self.assertEqual(replay(a.path)["capture_quality"]["wall_backsteps"],1)
            with self.assertRaisesRegex(ValueError,"wall clock"):replay(a.path,study=MarkoutStudy())
