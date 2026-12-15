import json
from pathlib import Path
from datetime import date,timedelta
import sys
import tempfile
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from binance_loss_regimes import analyze,bootstrap,day_start

class LossTests(unittest.TestCase):
    def setUp(self):
        t=tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        self.root=Path(t.name)
        self.p=self.root/"protocol.json"
        self.day=date(2026,1,1)
        self.p.write_text(json.dumps(dict(version=1,market="spot",start_day=str(self.day),end_day=str(self.day+timedelta(days=1)),
            low_max_bps=1,high_min_bps=5,margin_percentage_points=.05,block_days=2,min_events_per_group_day=10)))

    def report(self,i=0,offset=0,partial=False):
        d=self.day+timedelta(days=i)
        t=day_start(d)
        rows=[]
        for j,(vol,missing) in enumerate(((.5,0),(6,1))):
            rows.append(dict(utc_minute_ms=t+j*60000,expected=100,missing=missing,mismatch=0,
                reference_notional_usdt="100.0000000000000000",missing_notional_usdt=f"{missing}.0000000000000000",
                reference_realized_variation_bps=vol,reference_return_count=99))
        r=dict(version=1,minute_metric_version=2,market="spot",symbol="BTCUSDT",utc_day=str(d),
            window_ms=[t,t+(60000 if partial else 86400000)],reference_and_input_checks_ok=True,
            reference=dict(checksum_matches=True,sha256="a"*64,aggregate_id_holes=0,underlying_trade_id_holes=0,
                underlying_span_overlaps=0,timestamp_backsteps=0,all_day_rows=200,first_id=i*200+offset,last_id=i*200+199+offset,
                first_underlying_trade_id=i*200+offset,last_underlying_trade_id=i*200+199+offset),
            counts=dict(reference=200,matched=199,archive_only=1,field_mismatch=0,live_only=0),
            reference_notional_usdt="200.0000000000000000",missing_notional_usdt="1.0000000000000000",minute_diagnostics=rows)
        p=self.root/f"{i}.json"
        p.write_text(json.dumps(r))
        return p

    def test_descriptive_and_insufficient_days(self):
        r=analyze(self.p,[self.report(1),self.report(0)])
        self.assertFalse(r["joint_equivalence_established"])
        self.assertEqual(r["days"][0]["groups"]["high"]["missing_pct"],1)
        self.assertEqual(r["days"][0]["reference_empty_minutes"],1438)
        self.assertEqual(r["count_loss_equivalence"]["primary"]["status"],"insufficient_days")

    def test_missing_and_boundary(self):
        r=analyze(self.p,[self.report()])
        self.assertEqual(len(r["missing_days"]),1)
        self.assertFalse(r["count_loss_equivalence"]["equivalent"])
        r=analyze(self.p,[self.report(),self.report(1,offset=1)])
        self.assertEqual(len(r["reference_boundary_discontinuities"]),1)

    def test_bad_window_and_duplicate(self):
        with self.assertRaises(ValueError):
            analyze(self.p,[self.report(partial=True)])
        p=self.report()
        with self.assertRaises(ValueError):
            analyze(self.p,[p,p])

    def test_bad_totals(self):
        p=self.report()
        r=json.loads(p.read_text())
        r["minute_diagnostics"][0]["missing"]=1
        p.write_text(json.dumps(r))
        with self.assertRaises(ValueError):
            analyze(self.p,[p])

    def test_bootstrap_equivalence_and_difference(self):
        a=[.001*((i%5)-2) for i in range(60)]
        self.assertTrue(bootstrap(a,3,.05)["equivalent"])
        self.assertEqual(bootstrap([x+.2 for x in a],3,.05)["status"],"outside_margin")
        self.assertEqual(bootstrap([0.0]*60,3,.05)["status"],"degenerate_observations_no_inference")
        self.assertEqual(bootstrap(a[:10],3,.05)["status"],"insufficient_days")

if __name__=="__main__":
    unittest.main()
