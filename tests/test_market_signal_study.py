from fractions import Fraction
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from market_signal_study import Stats, signals, study_rows, summarize, run, HORIZONS, STEP


def row(n):
    return dict(grid_second=n,decision_mono_ns=n*STEP,quote={"mid_twice_fixed8":200},
                book_features=dict(mid_twice_fixed8="200",imbalance_numerator="1",
                    imbalance_denominator="2",microprice_fixed8_numerator="201",
                    microprice_fixed8_denominator="2",ofi_1s_fixed8="100000000",
                    ofi_5s_fixed8=None),trade_features=None,absorption=None)


def target(n,seconds):
    return dict(grid_second=n,decision_mono_ns=n*STEP,targets={
        str(h):dict(return_fraction={"numerator":"1","denominator":"10000"},
                    reason=None,target_mono_ns=(n+h)*STEP) if n+h<=seconds else
        dict(return_fraction=None,reason="capture_end") for h in HORIZONS})


class StudyTests(unittest.TestCase):
    def test_fixed_lattice_and_nulls(self):
        s=study_rows([row(n) for n in range(1,12)],[target(n,11) for n in range(1,12)],11)
        self.assertEqual(s["imbalance"]["5"]["scheduled"],3)
        self.assertEqual(s["imbalance"]["5"]["pairs"],2)
        self.assertEqual(s["imbalance"]["5"]["mean_signed_mid_bps"],1)
        self.assertEqual(s["tfi_1s"]["5"]["missing_feature"],3)
        self.assertEqual(s["tfi_1s"]["5"]["pairs"],0)
        self.assertIsNone(s["imbalance"]["5"]["pearson"])

    def test_absorption_missing_and_contrarian(self):
        r=row(6)
        self.assertIsNone(signals(r)["absorption_reversal"])
        r["absorption"]=dict(book_coverage_passed=True,label="buy_pressure_resisted",
                             available_mono_ns=6*STEP)
        self.assertEqual(signals(r)["absorption_reversal"],-1)
        r["absorption"]["available_mono_ns"]=7*STEP
        with self.assertRaises(ValueError):
            signals(r)

    def test_correlation_and_matched_baseline(self):
        s=Stats()
        for i in range(-40,40):
            s.observe(Fraction(i),Fraction(i))
        r=s.report()
        self.assertAlmostEqual(r["pearson"],1)
        self.assertEqual(r["active"],79)
        self.assertEqual(r["hit_fraction"],1)
        self.assertGreater(r["mean_signed_mid_bps"],r["matched_long_mid_bps"])

    def test_wrong_time_leakage_and_extra(self):
        with self.assertRaises(ValueError):
            study_rows([dict(row(1),targets={})],[target(1,1)],1)
        with self.assertRaises(ValueError):
            study_rows([row(1)],[target(2,2)],1)
        with self.assertRaises(ValueError):
            study_rows([row(1),row(2)],[target(1,1)],1)

    def test_market_separation(self):
        metrics=study_rows([row(1),row(2)],[target(1,2),target(2,2)],2)
        summary=summarize([dict(mode="binance",metrics=metrics)])
        self.assertEqual(summary["binance"]["imbalance"]["1"]["pairs"],1)
        self.assertEqual(summary["binance-futures"]["imbalance"]["1"]["pairs"],0)

    def test_duplicate_raw_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)/"batch"
            root.mkdir()
            entry=dict(state="ready",raw_sha256="same")
            (root/"manifest.json").write_text(json.dumps(dict(version=1,entries=[entry,entry])),encoding="utf-8")
            out=Path(d)/"report.json"
            with patch("market_signal_study.capture_study",return_value={}):
                with self.assertRaises(ValueError):
                    run([root],out)
            self.assertFalse(out.exists())


if __name__=="__main__":
    unittest.main()
