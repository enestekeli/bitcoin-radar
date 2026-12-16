import sys
from pathlib import Path
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from market_cross_study import Feed, basis, exact_rate, pair_returns, quote, GROUPS, STEP


def obs(t=1000,seq=1,mono=1):
    return dict(kind="event",seq=seq,session=1,receipt_wall_ms=t,receipt_mono_ns=mono)


def q(mid=200,session=1):
    return dict(mid_twice_fixed8=mid,session=session)


class CrossStudyTests(unittest.TestCase):
    def test_quote_unit_age_and_cross(self):
        p=dict(type="quote",price_unit="USD_per_BTC",exchange_time_ms=999,bid="99",ask="101")
        self.assertEqual(quote(obs(),p,"coinbase")["mid_twice_fixed8"],20_000_000_000)
        self.assertIsNone(quote(obs(4000),p,"coinbase"))
        with self.assertRaises(ValueError):
            quote(obs(),p,"bybit")
        p["ask"]="98"
        with self.assertRaises(ValueError):
            quote(obs(),p,"coinbase")

    def test_group_separation(self):
        self.assertEqual(len(set(sum(GROUPS,()))),8)
        self.assertNotIn("coinbase",GROUPS[0])
        self.assertNotIn("binance-futures",GROUPS[0])

    def test_pair_gap_and_session_reset(self):
        samples=[]
        for a,b in [(q(),q()),(q(202),q(204)),(None,q()),(q(),q()),(q(202,2),q(204))]:
            samples.append(dict(feeds={"a":{"quote":a},"b":{"quote":b}}))
        r=pair_returns(samples,"a","b")
        self.assertEqual(r,[None,(10_000_000_000,20_000_000_000),None,None,None])

    def test_exact_basis_rate_and_expiry(self):
        spot={"quote":q(200)}
        perp={"quote":q(202),"metrics":{
            "mark_price":{"value":102},"index_or_oracle_price":{"value":100},
            "funding_rate_fraction":{"value":exact_rate("-0.0001"),"raw_seq":1},
            "next_funding_ms":{"value":2000,"raw_seq":1}}}
        b=basis(spot,perp,1000)
        self.assertEqual(b["mid_basis_fraction"],{"numerator":"2","denominator":"200"})
        self.assertEqual(b["mark_index_premium_fraction"],{"numerator":"2","denominator":"100"})
        self.assertEqual(b["scheduled_rate_observation"]["value"],{"numerator":"-1","denominator":"10000"})
        self.assertIsNone(b["settled_funding"])
        self.assertIsNone(basis(spot,perp,2000)["scheduled_rate_observation"])

    def test_metric_partial_update_and_stale(self):
        f=Feed.__new__(Feed)
        from collections import Counter
        f.mode="bybit-futures";f.book=None;f.latest=None;f.metrics={};f.counts=Counter()
        f.head=None
        p=dict(type="derivative_metrics",exchange_time_ms=1000,price_unit="USDT_per_BTC",
               reference_kind="index",mark_price="100",index_or_oracle_price="99",
               funding_rate_fraction="0.0001",next_funding_ms=100000)
        f.consume(obs(mono=1),p)
        f.consume(obs(t=2000,seq=2,mono=STEP),dict(p,exchange_time_ms=2000,
                  mark_price="101",index_or_oracle_price=None,funding_rate_fraction=None,next_funding_ms=None))
        m=f.sample(STEP+1)["metrics"]
        self.assertEqual(m["mark_price"]["raw_seq"],2)
        self.assertEqual(m["index_or_oracle_price"]["raw_seq"],1)
        self.assertNotIn("index_or_oracle_price",f.sample(6*STEP)["metrics"])
        f.consume(dict(obs(),kind="session_end"),{})
        self.assertFalse(f.metrics)

    def test_rate_bound(self):
        for value in ("NaN","1e-4","0.1",None):
            with self.assertRaises(ValueError):
                exact_rate(value)


if __name__=="__main__":
    unittest.main()
