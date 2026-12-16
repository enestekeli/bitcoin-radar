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

    def test_per_trial_data_and_failed_report(self):
        with Journal(self.root,"basket","a"*64,2,dataset_mode="per_trial") as j:
            a=j.trial({"symbol":"A"},Config())
            with self.assertRaises(ValueError):
                j.complete(a,{})
            j.dataset_streams([],{"4h":[{"t":1}]},trial_id=a)
            j.complete(a,{})
            b=j.trial({"symbol":"B"},Config())
            j.fail_trial(b,ValueError())
            p=self.root/"partial.json"
            p.write_text("{}")
            j.finish_failed(p,"IncompleteBasket")
        result=verify(j.path,p)
        self.assertEqual(result["status"],"failed")
        self.assertTrue(result["report_verified"])
        self.assertEqual(result["trial_counts"],dict(started=0,completed=1,failed=1))

    def test_stream_identity(self):
        from bitcoin_radar.research.registry import stream_identity
        a=stream_identity([],{"hour":[{"t":1}],"minute":[{"t":2}]})
        b=stream_identity([],{"minute":[{"t":2}],"hour":[{"t":1}]})
        c=stream_identity([],{"hour":[{"t":2}],"minute":[{"t":1}]})
        self.assertEqual(a,b)
        self.assertNotEqual(a["rows_sha256"],c["rows_sha256"])
        with self.assertRaises(ValueError):
            with self.new() as j:
                j.dataset_streams([],{"hour":[]})

    def test_selector_and_perp_registration(self):
        from unittest.mock import patch
        from bitcoin_radar.research import selector_research,perp_research
        def loader(*args):
            return [{"t":1}],{}
        for module,pattern,result in (
            (selector_research,"selector-*.json",dict(failures={},valid_points=1)),
            (perp_research,"perp-direction-*.json",dict(groups=[],trades=[],signals={},overlapping_signals_skipped=0)),
        ):
            root=self.root/module.__name__.split(".")[-1]
            with patch.object(module,"evaluate",return_value=result),patch.object(module,"aggregate",side_effect=lambda rows,*args:rows):
                if module is selector_research:
                    module.run(root,loader,loader)
                else:
                    module.run(root,loader)
            report=next(root.glob(pattern))
            journal=next((root/"registry").glob("*.jsonl"))
            self.assertEqual(verify(journal,report)["status"],"completed")

    def test_run_id_create_only(self):
        j=self.new()
        j.stream.close()
        with self.assertRaises(FileExistsError):
            Journal(self.root,"fixture","a"*64,1,run_id=j.run_id)


if __name__=="__main__":
    unittest.main()
