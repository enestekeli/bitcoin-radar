import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from background_collector import (admission, command, latest_report, atomic_status,
                                  load_config, usage, RESERVE, MIN_FREE, GIB, SOURCES, MODES)


class CollectorTests(unittest.TestCase):
    def config(self):
        return dict(version=1, exe=str(Path.cwd()/"radar-market-live.exe"),
                    sources=SOURCES, segment_seconds=600, budget_gib=64)

    def test_reserve(self):
        self.assertIsNone(admission(0, RESERVE+MIN_FREE, 64))
        self.assertEqual(admission(0, RESERVE+MIN_FREE-1, 64), "filesystem_free_space")
        self.assertEqual(admission(64*GIB-RESERVE+1, 100*GIB, 64), "logical_budget")

    def test_config_and_rotation_resume(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            c = self.config()
            (root/"config.json").write_text(json.dumps(c), encoding="utf-8")
            self.assertEqual(load_config(root), c)
            capture = root/"rotation"
            self.assertEqual(command(c,capture)[1:],["--rotate",str(capture),"600","1",SOURCES,"64"])
            capture.mkdir()
            plan=dict(version=1,segment_seconds=600,selection=SOURCES,modes=MODES,budget_bytes=64*GIB)
            (capture/"rotation.json").write_text(json.dumps(plan), encoding="utf-8")
            self.assertEqual(command(c,capture)[1:],["--resume",str(capture),"1"])
            with self.assertRaises(ValueError):
                command(dict(c,budget_gib=128),capture)

    def test_partial_segment_and_status(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            capture=root/"rotation"
            part=capture/"segment-000000"
            part.mkdir(parents=True)
            (part/"binance.jsonl").write_bytes(b"partial")
            self.assertEqual(usage(capture),7)
            self.assertTrue(latest_report(capture)["report_missing"])
            atomic_status(root,"retrying",previous=latest_report(capture))
            self.assertEqual(json.loads((root/"status.json").read_text())["state"],"retrying")
            self.assertEqual((part/"binance.jsonl").read_bytes(),b"partial")
            atomic_status(root,"paused")
            self.assertFalse((root/"status.json.tmp").exists())

    def test_completed_report_distinguishes_health(self):
        with tempfile.TemporaryDirectory() as d:
            part=Path(d)/"segment-000000"
            part.mkdir()
            r=dict(all_sources_present=True,sources_with_complete_pipeline=6,
                   sources_with_accepted_market_samples=6,
                   results=[dict(telemetry=dict(synced_records=8),
                                 summary=dict(interruptions=1),
                                 health_monitor=dict(stale_samples=2,degraded_samples=1))])
            (part/"report.json").write_text(json.dumps(r),encoding="utf-8")
            s=latest_report(Path(d))
            self.assertTrue(s["complete_pipeline"])
            self.assertEqual(s["raw_records"],8)
            self.assertEqual(s["interruptions"],1)
            self.assertEqual(s["stale_samples"],2)


if __name__ == "__main__":
    unittest.main()
