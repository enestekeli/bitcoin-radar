import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from market_lead_lag import Grid, make_grid, correlations, signed_return, verify_clock, STEP, MAX_AGE, rows


def book(t,seq,mid=200,receipt=None,state="ready",session=1):
    return dict(version=1,available_mono_ns=t,raw_seq=seq,session=session,state=state,
                last_applied_raw_seq=seq,last_applied_receipt_mono_ns=t if receipt is None else receipt,
                bids_fixed8=[[mid//2-1,1]] if state=="ready" else None,
                asks_fixed8=[[mid//2+1,1]] if state=="ready" else None)


class LeadLagTests(unittest.TestCase):
    def test_strict_before_and_stale(self):
        g=Grid([book(STEP-MAX_AGE,1),book(STEP,2,202)],1)
        self.assertEqual(g.sample(STEP)["raw_seq"],1)
        self.assertEqual(g.sample(STEP+1)["raw_seq"],2)
        self.assertIsNone(g.sample(STEP+MAX_AGE+1))

    def test_closed_prevents_forward_fill(self):
        g=Grid([book(STEP-200,1),book(STEP-100,2,state="closed")],1)
        self.assertIsNone(g.sample(STEP))

    def test_grid_gaps_and_session_change(self):
        a=Grid([book(STEP-1,1),book(2*STEP-1,2,202),book(4*STEP-1,3,204),
                book(5*STEP-1,4,206,session=2)],1)
        b=Grid([book(i*STEP-1,i,200+2*i) for i in range(1,6)],1)
        samples,r=make_grid(a,b,5)
        self.assertIsNone(r[0]);self.assertIsNotNone(r[1])
        self.assertIsNone(r[2]);self.assertIsNone(r[3]);self.assertIsNone(r[4])
        self.assertIsNone(samples[2]["spot"])
        self.assertEqual(r[1][0],signed_return(200,202))

    def test_known_positive_lag_direction(self):
        x=[(i*i*7919+i*103)%1009-504 for i in range(200)]
        r=[(x[i],x[i-2] if i>=2 else 0) for i in range(len(x))]
        by_lag={v["lag_seconds"]:v for v in correlations(r)}
        self.assertAlmostEqual(by_lag[2]["correlation"],1.0)
        self.assertLess(by_lag[-2]["correlation"],0.95)
        self.assertEqual(by_lag[2]["pairs"],198)

    def test_missing_interval_not_stitched(self):
        r=[(1,2),(2,3),None,(3,4),(4,5)]
        by_lag={v["lag_seconds"]:v for v in correlations(r)}
        self.assertEqual(by_lag[2]["pairs"],0)
        self.assertEqual(by_lag[1]["pairs"],2)
        self.assertIsNone(by_lag[0]["correlation"])

    def test_constant_returns_no_correlation(self):
        self.assertEqual(correlations([(0,1)]*100)[3]["status"],"zero_variance")

    def test_signed_integer_return(self):
        self.assertEqual(signed_return(3,2),-333333333333)
        self.assertEqual(signed_return(3,4),333333333333)

    def test_clock_anchor_and_hash(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/"raw"
            p.write_text(json.dumps(dict(receipt_wall_ms=2000,receipt_mono_ns=STEP))+"\n")
            h=hashlib.sha256(p.read_bytes()).hexdigest()
            verify_clock(p,h,1000,1001)
            with self.assertRaises(ValueError):
                verify_clock(p,h,2000,2001)
            with self.assertRaises(ValueError):
                verify_clock(p,"0"*64,1000,1001)

    def test_grid_exhaustion_validates_trailing_rows(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/"books"
            data=b"".join((json.dumps(r)+"\n").encode() for r in [book(STEP-1,1),book(2*STEP,2)])
            p.write_bytes(data)
            m=dict(rows=2,books_bytes=len(data),books_sha256="0"*64,state_counts={"ready":2})
            g=Grid(rows(p,m),1)
            self.assertIsNotNone(g.sample(STEP))
            with self.assertRaises(ValueError):
                g.finish()


if __name__=="__main__":
    unittest.main()
