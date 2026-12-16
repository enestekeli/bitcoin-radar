import io,unittest,zipfile,tempfile
from datetime import date
from unittest.mock import patch
from cross_section import run,load_symbol,WARM,END
from quant_archive import parse_month,checked_symbol
from cross_section import dependence,correlations,protocol,SYMBOLS,WEEK

class CrossSectionTests(unittest.TestCase):
    def test_locked_universe(self):
        p,_=protocol()
        self.assertEqual(p["symbols"],SYMBOLS)
        self.assertEqual(len(set(SYMBOLS)),10)
        self.assertEqual(p["development_end"],"2024-12-01")
    def test_symbol_archive_identity(self):
        m=date(2024,1,1)
        t=1704067200000
        line=",".join(map(str,[t,100,101,99,100,1,t+3599999,100,1,.5,50,0]))
        b=io.BytesIO()
        with zipfile.ZipFile(b,"w") as z:z.writestr("ETHUSDT-1h-2024-01.csv",line)
        self.assertEqual(parse_month(b.getvalue(),m,allow_missing=True,symbol="ETHUSDT")[0]["t"],t)
        with self.assertRaises(ValueError):parse_month(b.getvalue(),m,allow_missing=True)
        with self.assertRaises(ValueError):checked_symbol("../ETHUSDT")
    def test_same_week_not_independent(self):
        rows=[dict(symbol=s,entry_t=0,r=1.) for s in SYMBOLS for _ in range(100)]
        r=dependence(rows)
        self.assertEqual(r["trades"],1000)
        self.assertEqual(r["nonempty_week_blocks"],1)
        self.assertIsNone(r["interval_r"])
    def test_cluster_bootstrap_repeatable(self):
        rows=[dict(symbol=s,entry_t=i*WEEK,r=float(i%3-1)) for i in range(36) for s in SYMBOLS]
        r=dependence(rows)
        self.assertEqual(r,dependence(rows));self.assertEqual(r["nonempty_week_blocks"],36)
        self.assertAlmostEqual(r["mean_r"],0)
        self.assertLess(r["interval_r"][0],0);self.assertGreater(r["interval_r"][1],0)
    def test_correlations_aligned_and_constant(self):
        a={i:i/100 for i in range(50)};b={i:-i/100 for i in range(20,60)};c={i:0. for i in range(50)}
        rows=correlations(dict(a=a,b=b,c=c))
        self.assertEqual(rows[0]["aligned_days"],30);self.assertAlmostEqual(rows[0]["correlation"],-1)
        self.assertIsNone(rows[1]["correlation"])

    def test_incomplete_basket_never_pooled(self):
        with tempfile.TemporaryDirectory() as d:
            r=dict(metrics=dict(buy_hold_return_pct=2),trades=[],equity=[])
            def load(symbol,*args):
                if symbol=="ETHUSDT":raise ValueError("missing")
                return [{"t":1,"c":100}],200,[]
            with patch("cross_section.load_symbol",side_effect=load),patch("cross_section.replay",return_value=r):
                out=run(d)
            self.assertEqual(out["status"],"incomplete_basket")
            self.assertEqual(out["attempted_symbols"],10)
            self.assertEqual(len(out["results"]),9)
            self.assertEqual(out["failures"][0]["symbol"],"ETHUSDT")
            self.assertIsNone(out["dependence"])
            self.assertIsNone(out["daily_return_correlations"])
            from pathlib import Path
            from bitcoin_radar.research.registry import verify
            path=Path(d)
            report=next(path.glob("cross-section-*.json"))
            journal=path/"registry"/(out["run_id"]+".jsonl")
            check=verify(journal,report)
            self.assertEqual(check["status"],"failed")
            self.assertEqual(check["trial_counts"],dict(started=0,completed=9,failed=1))
            self.assertTrue(check["report_verified"])
    def test_loader_requests_only_fixed_development_months(self):
        calls=[]
        def loader(month,root,symbol):
            calls.append((month,symbol))
            return [],{}
        with tempfile.TemporaryDirectory() as d:
            from pathlib import Path
            with self.assertRaisesRegex(ValueError,"coverage"):
                load_symbol("ETHUSDT",Path(d),loader)
        self.assertEqual(len(calls),38)
        self.assertEqual(min(x[0] for x in calls),WARM)
        self.assertTrue(all(m<END and s=="ETHUSDT" for m,s in calls))
