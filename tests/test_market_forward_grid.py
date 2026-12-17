import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from market_forward_grid import JoinedGrid, sample_grid, labels, STEP, joined_rows
from market_absorption import CoverageGrid


def book(seq, ns, *, state="ready", session=1, anchor=1, mid=200):
    return dict(raw_seq=seq, available_mono_ns=ns, session=session,
                state=state, anchor_raw_seq=anchor,
                last_applied_receipt_mono_ns=ns, last_applied_raw_seq=seq,
                bids_fixed8=[[mid//2-1,1]], asks_fixed8=[[mid//2+1,1]])


def joint(b, trade=None):
    return dict(version=1, raw_seq=b["raw_seq"], session=b["session"],
                available_mono_ns=b["available_mono_ns"], available_wall_ms=1000,
                book_state=b["state"], book_features={"mid_twice_fixed8":str(
                    b["bids_fixed8"][0][0]+b["asks_fixed8"][0][0])} if b["state"]=="ready" else None,
                trade_features={"1s": None}, last_trade_receipt_mono_ns=trade)


def grid(bs, seconds, allowed=True):
    return sample_grid(CoverageGrid(iter(bs)), JoinedGrid(iter(map(joint,bs))), seconds, allowed)


class ForwardTests(unittest.TestCase):
    def test_boundary_tie_excluded_and_tail_censored(self):
        bs = [book(1,STEP-1),book(2,STEP,mid=220),book(3,2*STEP-1,mid=240)]
        r = grid(bs,2)
        self.assertEqual(r[0]["feature_raw_seq"],1)
        self.assertEqual(r[1]["feature_raw_seq"],3)
        targets = list(labels(r,True))
        self.assertEqual(targets[0]["targets"]["1"]["return_fraction"],
                         {"numerator":"40","denominator":"200"})
        self.assertEqual(targets[1]["targets"]["1"]["reason"],"capture_end")
        self.assertNotIn("targets",r[0])

    def test_transient_break_and_stale_grid(self):
        bs = [book(1,STEP-1),book(2,STEP+1,state="invalid"),
              book(3,2*STEP-1),book(4,3*STEP-STEP//2-1)]
        r = grid(bs,3)
        self.assertIsNone(r[2]["quote"])
        self.assertEqual(list(labels(r,True))[0]["targets"]["1"]["reason"],"coverage_break")

    def test_all_horizons_and_gate(self):
        bs = [book(i,i*STEP-1,mid=200+2*i) for i in range(1,62)]
        r = grid(bs,61)
        target = list(labels(r,True))[0]["targets"]
        for k in (1,5,15,30,60):
            self.assertEqual(target[str(k)]["return_fraction"]["numerator"],str(2*k))
        self.assertIsNone(grid(bs,1,False)[0]["book_features"])
        self.assertEqual(list(labels(r,False))[0]["targets"]["1"]["reason"],"quality_blocked")

    def test_trade_staleness_and_join_identity(self):
        b = book(1,20*STEP-1)
        j = joint(b,trade=STEP)
        r = sample_grid(CoverageGrid([b]),JoinedGrid([j]),20,True)
        self.assertIsNone(r[-1]["trade_features"])
        with self.assertRaises(ValueError):
            sample_grid(CoverageGrid([b]),JoinedGrid([dict(j,session=2)]),20,True)

    def test_join_file_integrity(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/"joined.jsonl"
            data=(json.dumps(joint(book(1,1)))+"\n").encode()
            p.write_bytes(data)
            m=dict(rows=1,bytes=len(data),joined_sha256=hashlib.sha256(data).hexdigest())
            self.assertEqual(len(list(joined_rows(p,m))),1)
            p.write_bytes(data.replace(b'"session": 1',b'"session": 2'))
            with self.assertRaises(ValueError):
                list(joined_rows(p,m))


if __name__ == "__main__":
    unittest.main()
