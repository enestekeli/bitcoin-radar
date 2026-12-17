import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"scripts"))
from market_absorption_join import merge, checked_rows, STEP
from market_rotation_research import run


def grid(n=7):
    return [dict(version=1, grid_second=i, decision_mono_ns=i*STEP,
                 quote=dict(raw_seq=i, mid_twice_fixed8=200)) for i in range(1,n+1)]


def window(**kw):
    r=dict(version=1, start_mono_ns=STEP, available_mono_ns=6*STEP,
           label="buy_pressure_resisted", book_coverage_passed=True,
           end_book_raw_seq=6, end_mid_twice_fixed8="200")
    r.update(kw)
    return r


class AbsorptionJoinTests(unittest.TestCase):
    def test_only_completed_boundary(self):
        r=list(merge(grid(),[window()],7,True))
        self.assertEqual([x["grid_second"] for x in r if x["absorption"]], [6])
        self.assertNotIn("absorption",grid()[0])

    def test_blocked_and_gate(self):
        self.assertTrue(all(r["absorption"] is None for r in merge(
            grid(),[window(label="book_coverage_blocked",book_coverage_passed=False)],7,True)))
        self.assertTrue(all(r["absorption"] is None for r in merge(grid(),[window()],7,False)))

    def test_mismatch_and_extra(self):
        for rows in ([],[window(available_mono_ns=5*STEP)],
                     [window(end_book_raw_seq=9)],[window(),window()]):
            with self.assertRaises(ValueError):
                list(merge(grid(),rows,7,True))

    def test_digest(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/"rows"
            data=(json.dumps(window())+"\n").encode()
            p.write_bytes(data)
            m=dict(rows=1,bytes=len(data),sha256=hashlib.sha256(data).hexdigest())
            self.assertEqual(len(list(checked_rows(p,m,10))),1)
            p.write_bytes(data+b" ")
            with self.assertRaises(ValueError):
                list(checked_rows(p,m,10))


class BatchTests(unittest.TestCase):
    def test_unverified_skipped(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)/"rotation"
            root.mkdir()
            fake=dict(segments=[dict(segment="segment-000000",state="degraded")],
                      next_after=0,more_eligible=False)
            with patch("market_rotation_research.MIN_FREE",0), patch(
                    "market_rotation_research.verify_rotation",return_value=fake), patch(
                    "market_rotation_research.run_source") as source:
                r=run(root,Path(d)/"output")
                source.assert_not_called()
            self.assertEqual(r["ready"],0)
            self.assertEqual(len(r["entries"]),2)
            self.assertEqual(r["entries"][0]["reason"],"segment_degraded")

    def test_disk_guard_and_bounds(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)/"rotation"
            root.mkdir()
            out=Path(d)/"out"
            with self.assertRaises(ValueError):
                run(root,out,limit=5)
            with patch("market_rotation_research.MIN_FREE",10**30):
                with self.assertRaises(ValueError):
                    run(root,out)
            self.assertFalse(out.exists())


if __name__ == "__main__":
    unittest.main()
