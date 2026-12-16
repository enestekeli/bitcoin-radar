import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"scripts"))
from market_book_features import Features, build, ofi, l1_features
import test_market_book_replay as fixtures


def row(t, seq, session=1, anchor=1, receipt=None):
    return dict(available_mono_ns=t,last_applied_raw_seq=seq,
                last_applied_receipt_mono_ns=t if receipt is None else receipt,
                session=session,anchor_raw_seq=anchor)


class FeatureMathTests(unittest.TestCase):
    def test_ofi_all_price_directions(self):
        old = (99, 5, 101, 7)
        self.assertEqual(ofi(old,(99,8,101,4)),6)
        self.assertEqual(ofi(old,(100,3,102,4)),10)
        self.assertEqual(ofi(old,(98,3,100,4)),-9)
        self.assertEqual(ofi(old,old),0)

    def test_microprice_exact(self):
        f = l1_features((99,3,101,1))
        self.assertEqual(f["microprice_fixed8_numerator"],"402")
        self.assertEqual(f["microprice_fixed8_denominator"],"4")
        self.assertEqual(f["mid_twice_fixed8"],"200")
        self.assertEqual(f["spread_fixed8"],"2")
        self.assertEqual((f["imbalance_numerator"],f["imbalance_denominator"]),("2","4"))

    def test_window_boundary_and_reset(self):
        f = Features()
        self.assertIsNone(f.observe(row(0,1),(99,5,101,7))["ofi_event_fixed8"])
        x = f.observe(row(500_000_000,2),(99,8,101,4))
        self.assertEqual(x["ofi_event_fixed8"],"6")
        self.assertIsNone(x["ofi_1s_fixed8"])
        x = f.observe(row(1_000_000_000,3),(99,9,101,4))
        self.assertEqual(x["ofi_1s_fixed8"],"7")
        x = f.observe(row(1_500_000_000,4),(99,9,101,4))
        self.assertEqual(x["ofi_1s_fixed8"],"1")
        self.assertIsNone(x["ofi_5s_fixed8"])
        f.observe({},None)
        x = f.observe(row(2_000_000_000,5),(99,20,101,4))
        self.assertIsNone(x["ofi_event_fixed8"])
        self.assertIsNone(x["ofi_1s_fixed8"])

    def test_five_seconds_and_stale_reset(self):
        f = Features()
        for i in range(6):
            x = f.observe(row(i*1_000_000_000,i+1),(99,5+i,101,7))
        self.assertEqual(x["ofi_5s_fixed8"],"5")
        x = f.observe(row(8_000_000_000,7),(99,20,101,7))
        self.assertIsNone(x["ofi_event_fixed8"])
        self.assertIsNone(x["ofi_5s_fixed8"])

    def test_duplicate_not_event_and_session_reset(self):
        f = Features()
        f.observe(row(0,1),(99,5,101,7))
        x = f.observe(row(1_000_000_000,1,receipt=0),(99,5,101,7))
        self.assertIsNone(x["ofi_event_fixed8"])
        self.assertEqual(x["ofi_1s_fixed8"],"0")
        with self.assertRaises(ValueError):
            f.observe(row(1_000_000_001,1,receipt=0),(99,8,101,7))
        x = f.observe(row(1_000_000_002,2,session=2),(99,8,101,7))
        self.assertIsNone(x["ofi_event_fixed8"])


class FeatureIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.fixture = fixtures.BookExportTests()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)

    def run_export(self):
        x = self.fixture
        output = x.base/"features"
        r = build(x.raw,x.norm,x.out,output)
        rows = [json.loads(l) for l in (output/"features.jsonl").read_bytes().splitlines()]
        return r, rows

    def test_valid_replay_to_features(self):
        self.fixture.fixture(after=[fixtures.delta(11,11,[["99","3"]]),fixtures.delta(12,12,[["99","4"]])])
        r, rows = self.run_export()
        self.assertTrue(r["quality_gate"]["development_book_features_allowed"])
        self.assertFalse(r["quality_gate"]["trading_ready"])
        self.assertFalse(r["quality_gate"]["holdout_eligible"])
        self.assertEqual(r["feature_availability_counts"]["l1"],2)
        self.assertIsNone(rows[2]["features"]["ofi_event_fixed8"])
        self.assertEqual(rows[3]["features"]["ofi_event_fixed8"],"100000000")

    def test_failed_replay_blocks_all_features(self):
        self.fixture.fixture(after=[fixtures.delta(11,11),fixtures.delta(13,13)],depth=1,interrupted=True)
        r, rows = self.run_export()
        self.assertFalse(r["quality_gate"]["development_book_features_allowed"])
        self.assertIn("collector_interruptions",r["quality_gate"]["blocking_reasons"])
        self.assertTrue(all(x["features"] is None for x in rows))

    def test_tamper_and_missing_book_row(self):
        self.fixture.fixture(after=[fixtures.delta(11,11)])
        path = self.fixture.out/"books.jsonl"
        lines = path.read_bytes().splitlines(keepends=True)
        path.write_bytes(b"".join(lines[:2]+lines[3:]))
        with self.assertRaises(ValueError):
            self.run_export()
        self.assertFalse((self.fixture.base/"features"/"manifest.json").exists())


if __name__ == "__main__":
    unittest.main()
