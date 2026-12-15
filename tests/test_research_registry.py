import json
from pathlib import Path
import tempfile
import unittest

from bitcoin_radar.research.registry import Journal, verify
from backtest import Config


class RegistryTests(unittest.TestCase):
    def setUp(self):
        t=tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        self.root=Path(t.name)

    def new(self,n=1):
        return Journal(self.root,"fixture","a"*64,n)

    def completed(self):
        with self.new() as j:
            j.dataset([{"sha256":"b"*64}],[{"t":1,"c":100}])
            k=j.trial({"interval":"4h"},Config())
            j.complete(k,{"trade_count":0})
            p=self.root/"report.json"
            p.write_text("{}")
            j.finish(p)
        return j.path,p

    def test_completion_and_report(self):
        path,p=self.completed()
        r=verify(path,p)
        self.assertEqual(r["status"],"completed")
        self.assertEqual(r["trial_counts"]["completed"],1)
        self.assertTrue(r["report_verified"])
        p.write_text("[]")
        with self.assertRaises(ValueError):
            verify(path,p)

    def test_failure_and_incomplete(self):
        with self.assertRaises(RuntimeError):
            with self.new() as j:
                j.dataset([], [{"t":1}])
                k=j.trial({},Config())
                j.fail_trial(k,RuntimeError())
                raise RuntimeError("fixture")
        self.assertEqual(verify(j.path)["status"],"failed")
        self.assertEqual(verify(j.path)["trial_counts"]["failed"],1)
        j=self.new()
        j.stream.close()
        self.assertEqual(verify(j.path)["status"],"incomplete")

    def test_duplicate_trial_and_missing_grid(self):
        with self.assertRaises(ValueError):
            with self.new(2) as j:
                j.dataset([], [{"t":1}])
                k=j.trial({},Config())
                j.complete(k,{})
                j.trial({},Config())
        self.assertEqual(verify(j.path)["status"],"failed")

    def test_tamper_and_truncate(self):
        path,_=self.completed()
        original=path.read_bytes()
        path.write_bytes(original.replace(b'"trade_count":0',b'"trade_count":1'))
        with self.assertRaises(ValueError):
            verify(path)
        path.write_bytes(original[:-1])
        with self.assertRaises(ValueError):
            verify(path)

    def test_fail_before_dataset(self):
        with self.assertRaises(OSError):
            with self.new() as j:
                raise OSError("fixture")
        self.assertEqual(verify(j.path)["trial_counts"]["completed"],0)
        self.assertEqual(verify(j.path)["status"],"failed")

    def test_run_id_create_only(self):
        j=self.new()
        j.stream.close()
        with self.assertRaises(FileExistsError):
            Journal(self.root,"fixture","a"*64,1,run_id=j.run_id)


if __name__=="__main__":
    unittest.main()
