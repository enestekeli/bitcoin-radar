import tempfile,unittest
from unittest.mock import Mock,patch
from micro_checkpoint import ShadowCheckpoint,history,read_checkpoint
from micro_shadow import MicroShadow

class CheckpointTests(unittest.TestCase):
    def test_periodic_and_final(self):
        with tempfile.TemporaryDirectory() as d:
            s=MicroShadow();c=ShadowCheckpoint(d,s,lambda:dict(state="recording"),interval=60)
            c.start();s.close();c.close()
            v=read_checkpoint(c.path)
            self.assertTrue(v["final"])
            self.assertEqual(v["shadow"]["state"],"stopped")
            self.assertEqual(c.report()["state"],"closed")
            self.assertGreaterEqual(c.report()["writes"],1)
            self.assertEqual(len(history(d)["sessions"]),1)
    def test_separate_sessions_and_incomplete(self):
        with tempfile.TemporaryDirectory() as d:
            s=MicroShadow()
            a=ShadowCheckpoint(d,s,lambda:dict(state="failed"))
            b=ShadowCheckpoint(d,s,lambda:dict(state="recording"))
            self.assertTrue(a._save());self.assertTrue(b._save())
            self.assertFalse(read_checkpoint(a.path)["final"])
            self.assertNotEqual(a.path,b.path)
            self.assertEqual(len(history(d)["sessions"]),2)
    def test_atomic_failure_preserves_prior(self):
        with tempfile.TemporaryDirectory() as d:
            s=MicroShadow();c=ShadowCheckpoint(d,s,lambda:dict(state="recording"))
            self.assertTrue(c._save());before=c.path.read_bytes()
            with patch("micro_checkpoint.os.replace",side_effect=OSError("disk")):
                self.assertFalse(c._save())
            self.assertEqual(c.path.read_bytes(),before)
            self.assertEqual(c.report()["state"],"failed")
            self.assertFalse(c.tmp.exists())
    def test_file_cap_does_not_delete(self):
        with tempfile.TemporaryDirectory() as d:
            s=MicroShadow();a=ShadowCheckpoint(d,s,lambda:{});b=ShadowCheckpoint(d,s,lambda:{})
            self.assertTrue(a._save())
            with patch("micro_checkpoint.MAX_FILES",1):
                self.assertFalse(b._save())
            self.assertTrue(a.path.exists())
            self.assertFalse(b.path.exists())
