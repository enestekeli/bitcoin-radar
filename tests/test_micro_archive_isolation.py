import tempfile,unittest
from unittest.mock import Mock,patch
from micro_archive import ArchiveRecorder,RotatingArchive
from live import LiveMarket
from micro_replay import replay

class ArchiveIsolationTests(unittest.TestCase):
    def test_submit_exception_does_not_escape_or_retry(self):
        live=LiveMarket(lambda:{})
        live.archive=Mock()
        live.archive.submit.side_effect=RuntimeError("disk failure")
        live.archive.report.return_value={"state":"recording"}
        self.assertFalse(live.archive_event("session_begin",{}))
        self.assertFalse(live.archive_event("event",{},1,2))
        live.archive.submit.assert_called_once()
        live.archive.fail.assert_called_once_with("RuntimeError")
        self.assertEqual(live.archive_report()["state"],"failed")
    def test_close_timeout_marks_archive(self):
        live=LiveMarket(lambda:{})
        live.archive=Mock();live.thread=Mock()
        live.thread.is_alive.return_value=True
        live.close_archive()
        live.archive.fail.assert_called_once_with("live_stop_timeout")
        live.archive.close.assert_called_once()
    def test_writer_unexpected_failure(self):
        with tempfile.TemporaryDirectory() as d:
            a=ArchiveRecorder(d,reserve_bytes=0)
            a.start()
            with patch("micro_archive.encode_payload",side_effect=RuntimeError("codec")):
                a.submit("session_begin",{});a.close()
            self.assertEqual(a.report()["state"],"failed")
            self.assertEqual(a.report()["error"],"RuntimeError")
            self.assertEqual(replay(a.path)["capture_state"],"failed")
    def test_explicit_failure_not_clean(self):
        with tempfile.TemporaryDirectory() as d:
            a=RotatingArchive(d,soft_bytes=100000,max_bytes=1024**2,total_bytes=4*1024**2,reserve_bytes=0)
            a.start();a.submit("session_begin",{});a.fail("producer_failure");a.close()
            self.assertEqual(a.report()["state"],"failed")
            self.assertFalse(replay(a.current.path)["clean_end"])
