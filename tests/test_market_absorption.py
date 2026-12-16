import sys
from pathlib import Path
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from market_absorption import classify,CoverageGrid,window_rows,MIN_GROSS,STEP
from test_market_trade_features import event


def book(t,seq,state="ready"):
    return dict(version=1,available_mono_ns=t,raw_seq=seq,session=1,state=state,
                anchor_raw_seq=1,last_applied_raw_seq=seq,last_applied_receipt_mono_ns=t,
                bids_fixed8=[[9999,1]] if state=="ready" else None,
                asks_fixed8=[[10001,1]] if state=="ready" else None)


class AbsorptionTests(unittest.TestCase):
    def test_labels(self):
        self.assertEqual(classify(MIN_GROSS,0,10,20000,20001),"buy_pressure_resisted")
        self.assertEqual(classify(0,MIN_GROSS,10,20000,19999),"sell_pressure_resisted")
        self.assertEqual(classify(MIN_GROSS,0,9,20000,20000),"insufficient_activity")
        self.assertEqual(classify(MIN_GROSS,MIN_GROSS,20,20000,20000),"balanced_flow")
        self.assertEqual(classify(MIN_GROSS,0,10,20000,19990),"material_price_move")

    def test_hidden_gap_between_ticks(self):
        g=CoverageGrid([book(STEP-1,1),book(STEP+100,2,"uncovered"),book(2*STEP-1,3)])
        a,b=g.sample(STEP),g.sample(2*STEP)
        self.assertNotEqual(a["generation"],b["generation"])

    def test_exact_window_and_availability(self):
        g=CoverageGrid([book(i*STEP-1,i) for i in range(1,12)])
        records=[]
        for i,t in enumerate([STEP-1,STEP,2*STEP,6*STEP-1,6*STEP,11*STEP]):
            r,p=event(i+1,price="100",qty="100",stamp=1000)
            import json
            records.append((dict(kind="event",receipt_mono_ns=t,receipt_wall_ms=1000,
                                 raw=json.dumps(r)),p,None))
        records.append((None,None,("a","b")))
        result=list(window_rows(g,records,11,("a","b")))
        self.assertEqual([x["aggregate_count"] for x in result],[3,1])
        self.assertEqual(result[0]["available_mono_ns"],6*STEP)
        self.assertTrue(result[0]["book_coverage_passed"])

    def test_missing_grid_blocks_window(self):
        g=CoverageGrid([book(i*STEP-1,i) for i in (1,2,4,5,6)])
        result=list(window_rows(g,[(None,None,("a","b"))],6,("a","b")))
        self.assertEqual(result[0]["label"],"book_coverage_blocked")


if __name__=="__main__":
    unittest.main()
