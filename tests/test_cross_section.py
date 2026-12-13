import io,unittest,zipfile,tempfile
from datetime import date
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
