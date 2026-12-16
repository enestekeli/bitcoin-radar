from fractions import Fraction as F
import unittest
from bitcoin_radar.research.carry_research import (
    leg_accounting,evaluate,protocol,START,END,HOUR,ms
)


class CarryTests(unittest.TestCase):
    def fixture(self):
        lo,hi=ms(START),ms(END)
        hours=list(range(lo,hi,HOUR))
        s=[dict(t=t,o=100) for t in hours]
        p=[dict(t=t,o=101) for t in hours]
        m=[dict(t=t,o=100) for t in hours]
        f=[dict(t=t,source_t=t+100,rate="0.0001") for t in range(lo,hi,8*HOUR)]
        return s,p,m,f

    def test_four_leg_cost_and_basis(self):
        x=leg_accounting(F(100),F(110),F(102),F(111),F(1,10))
        self.assertEqual(x["basis_pnl"],1)
        self.assertEqual(x["four_leg_turnover"],423)
        self.assertEqual(x["fee"],F(423,1000))
        self.assertEqual(x["slippage"],F(423,2000))
        self.assertEqual(x["net_before_capital_cost"]-x["without_funding"],F(1,10))

    def test_actual_settlements_and_incremental(self):
        r=evaluate(*self.fixture())
        self.assertEqual(r["summary"]["days"],30)
        self.assertEqual(r["summary"]["funding_settlements"],60)
        self.assertEqual(r["summary"]["equal_day_mean_incremental_funding_bps"],
                         {"numerator":"2","denominator":"1"})
        self.assertEqual(r["summary"]["positive_net_days"],0)
        self.assertFalse(r["holdout_read"])
        self.assertEqual(len(r["days"][0]["funding_payments"]),2)

    def test_negative_funding_debits_short(self):
        s,p,m,f=self.fixture()
        for r in f:r["rate"]="-0.0001"
        r=evaluate(s,p,m,f)
        self.assertEqual(r["summary"]["equal_day_mean_incremental_funding_bps"],
                         {"numerator":"-2","denominator":"1"})

    def test_missing_data_and_invalid_settlement_fail(self):
        s,p,m,f=self.fixture()
        with self.assertRaises(ValueError):
            evaluate(s[:-1],p,m,f)
        f[0]["source_t"]+=HOUR
        with self.assertRaises(ValueError):
            evaluate(s,p,m,f)

    def test_protocol_frozen(self):
        p,h=protocol()
        self.assertEqual(p["entry_hour_utc"],1)
        self.assertEqual(len(h),64)


if __name__=="__main__":
    unittest.main()
