import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from rotation_verify import verify_rotation, MODES


class RotationVerifyTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        self.root = self.base / "rotation"
        self.root.mkdir()
        (self.root / "rotation.json").write_text(json.dumps(
            dict(version=1, modes=MODES, segment_seconds=600)), encoding="utf-8")

    def segment(self, n, report=True):
        p = self.root / f"segment-{n:06d}"
        p.mkdir()
        if report:
            (p / "report.json").write_text("{}", encoding="utf-8")
        return p

    def fake_load(self, segment):
        return dict(modes=MODES, requested_seconds=600), {}, "raw-run", "report"

    def fake_bundle(self, segment, output):
        output.mkdir()
        return dict(run_sha256="raw-run", report_sha256="report",
                    all_observation_sources_verified=True, observation_sources_verified=6)

    def test_active_excluded_and_cursor(self):
        self.segment(0)
        self.segment(1)
        active = self.segment(2)
        with patch("rotation_verify.load_bundle", side_effect=self.fake_load), patch(
                "rotation_verify.run_bundle", side_effect=self.fake_bundle) as verify:
            r = verify_rotation(self.root, self.base / "first", limit=1)
            self.assertEqual(r["next_after"], 0)
            self.assertTrue(r["more_eligible"])
            s = verify_rotation(self.root, self.base / "second", after=r["next_after"])
            self.assertEqual(s["counts"]["verified"], 1)
            self.assertEqual(s["next_after"], 1)
            self.assertEqual(s["newest_excluded"], active.name)
            self.assertNotIn(active, [c.args[0] for c in verify.call_args_list])

    def test_missing_report_is_not_verified(self):
        self.segment(0, False)
        self.segment(1)
        with patch("rotation_verify.run_bundle") as verify:
            r = verify_rotation(self.root, self.base / "out")
            verify.assert_not_called()
        self.assertEqual(r["counts"]["missing_report"], 1)
        self.assertEqual(r["next_after"], 0)

    def test_no_segments_and_explicit_stopped(self):
        self.segment(0)
        r = verify_rotation(self.root, self.base / "empty")
        self.assertEqual(r["segments"], [])
        with patch("rotation_verify.load_bundle", side_effect=self.fake_load), patch(
                "rotation_verify.run_bundle", side_effect=self.fake_bundle):
            r = verify_rotation(self.root, self.base / "stopped", stopped=True)
        self.assertEqual(r["counts"]["verified"], 1)

    def test_plan_mismatch_and_create_only(self):
        self.segment(0)
        self.segment(1)
        output = self.base / "out"
        with patch("rotation_verify.load_bundle", return_value=(
                dict(modes=["binance"], requested_seconds=600), {}, "a", "b")), patch(
                "rotation_verify.run_bundle") as verify:
            r = verify_rotation(self.root, output)
            verify.assert_not_called()
        self.assertEqual(r["counts"]["invalid"], 1)
        with self.assertRaises(ValueError):
            verify_rotation(self.root, output)
        with self.assertRaises(ValueError):
            verify_rotation(self.root, self.root / "inside")


if __name__ == "__main__":
    unittest.main()
