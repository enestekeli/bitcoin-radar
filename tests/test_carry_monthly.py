import tempfile
from pathlib import Path
import unittest
from bitcoin_radar.research.carry_monthly import evaluate,protocol,run
from bitcoin_radar.research.registry import verify
import test_carry_research as fixtures


class MonthlyTests(unittest.TestCase):
    def fixture(self):
        return fixtures.CarryTests().fixture()

    def test_monthly_turnover_and_settlements(self):
        r=evaluate(*self.fixture())
        s=r["summary"]
        self.assertEqual(s["holding_hours"],718)
        self.assertEqual(s["funding_settlements"],89)
        self.assertEqual(s["daily_funding_settlements"],60)
        self.assertEqual(s["monthly_order_legs"],4)
        self.assertEqual(s["daily_order_legs"],120)
        c=s["scenarios"][0]
        self.assertEqual(c["monthly_total_cost"],{"numerator":"603","denominator":"1000"})
        self.assertEqual(c["daily_total_cost"],{"numerator":"1809","denominator":"100"})
        self.assertEqual(c["monthly_net_before_capital_cost"],{"numerator":"287","denominator":"1000"})
        self.assertEqual(s["scenarios"][1]["monthly_total_cost"],{"numerator":"251","denominator":"500"})

    def test_negative_rate_and_missing_data(self):
        s,p,m,f=self.fixture()
        for row in f:
            row["rate"]="-0.0001"
        r=evaluate(s,p,m,f)
        self.assertEqual(r["summary"]["funding_pnl"],{"numerator":"-89","denominator":"100"})
        with self.assertRaises(ValueError):
            evaluate(s,p,m,f[:-1])

    def test_protocol_and_both_journals(self):
        p,h=protocol()
        self.assertEqual(len(p["fee_scenarios"]),2)
        self.assertEqual(len(h),64)
        s,p,m,f=self.fixture()
        calls=[]
        def loader(path):
            calls.append(path)
            return dict(spot=s,klines=p,markPriceKlines=m,fundingRate=f),[dict(kind="synthetic")]
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            run(root,loader,both=True)
            self.assertEqual(len(calls),1)
            reports=list(root.glob("carry-*.json"))
            self.assertEqual(len(reports),2)
            for report in reports:
                ident=report.stem.split("-")[-1]
                self.assertEqual(verify(root/"registry"/(ident+".jsonl"),report)["status"],"completed")


if __name__=="__main__":
    unittest.main()
