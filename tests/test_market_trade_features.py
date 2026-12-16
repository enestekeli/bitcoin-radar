import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from market_trade_features import Flow, Window, build, trade
from verify_normalization import INPUT_NAMES


def line(x):
    return (json.dumps(x,separators=(",",":"))+"\n").encode()


def sha(b):
    return hashlib.sha256(b).hexdigest()


def event(ident,maker=False,price="100",qty="0.1",stamp=1000):
    r=dict(stream="btcusdt@aggTrade",data=dict(e="aggTrade",s="BTCUSDT",a=ident,f=ident,l=ident,
           E=stamp,T=stamp,p=price,q=qty,m=maker))
    p=dict(type="trade_batch",rows=[dict(trade_id=str(ident),price=price,quantity=qty,
           exchange_time_ms=stamp,source_time=stamp,side="buy" if maker else "sell",
           side_role="maker",taker_side="sell" if maker else "buy",price_unit="USDT_per_BTC",
           quantity_unit="BTC",aggregation="provider_aggregate",normal_quantity=None)])
    return r,p


class FlowTests(unittest.TestCase):
    def test_maker_direction_exact(self):
        r,p=event(1,True)
        self.assertEqual(trade(r,p)[:4],(1,10_000_000_000,10_000_000,"sell"))
        p["rows"][0]["taker_side"]="buy"
        with self.assertRaises(ValueError):
            trade(r,p)

    def test_exact_notional_ratio_and_window(self):
        w=Window(1000)
        self.assertIsNone(w.observe(0,0,("buy",100)))
        self.assertIsNone(w.observe(500,0,("sell",25)))
        x=w.observe(1000,0,("buy",75))
        self.assertEqual(x["tfi_numerator"],"50")
        self.assertEqual(x["tfi_denominator"],"100")
        x=w.observe(2000,0)
        self.assertEqual(x["gross_notional_fixed16"],"0")
        self.assertIsNone(x["tfi_numerator"])

    def test_gap_sticky_and_reset(self):
        f=Flow()
        f.observe(0,(1,100,1,"buy",1,1))
        self.assertIsNone(f.observe(100,(3,100,1,"sell",1,1)))
        self.assertEqual(f.stats["candidate_missing_ids"],1)
        self.assertIsNone(f.observe(200,(4,100,1,"buy",1,1)))
        f.reset()
        self.assertIsNotNone(f.observe(300,(50,100,1,"buy",1,1)))

    def test_stale_and_warmup(self):
        f=Flow()
        f.observe(0,(1,100,1,"buy",1,1))
        self.assertIsNone(f.observe(16_000_000_000))
        x=f.observe(16_000_000_001,(2,100,1,"buy",1,1))
        self.assertTrue(all(v is None for v in x.values()))
        self.assertEqual(f.stats["stale_resets"],1)

    def test_duplicate_rejected(self):
        f=Flow()
        f.observe(0,(1,100,1,"buy",1,1))
        self.assertIsNone(f.observe(1,(1,100,1,"buy",1,1)))
        self.assertEqual(f.stats["duplicate_or_regressed_ids"],1)


class TradeExportTests(unittest.TestCase):
    def setUp(self):
        t=tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        self.base=Path(t.name)
        self.raw=self.base/"raw"
        self.norm=self.base/"norm"
        self.out=self.base/"out"

    def fixture(self,ids=(10,11,12),tamper=False,market="spot"):
        meta=dict(venue="binance",market=market,symbol="BTCUSDT",requested_seconds=60)
        summary=dict(depth=0,trade=len(ids),old=0,sessions=1,interruptions=0)
        if market!="spot":
            summary.update(mark=0,liquidation=0,oi=0,oi_errors=0)
        data=[("run_begin",0,meta,{"type":"run_begin"}),("session_begin",1,"",{"type":"session_begin"})]
        for i,ident in enumerate(ids):
            r,p=event(ident,maker=i==1,stamp=1000+1000*i)
            if tamper and i==1:
                p["rows"][0]["taker_side"]="buy"
            data.append(("event",1,r,p))
        data.extend([("session_end",1,"time limit",{"type":"session_end","reason":"time limit"}),
                     ("run_end",0,summary,{"type":"run_end","raw_summary":summary})])
        raw,norm=b"",b""
        for i,(kind,sid,body,p) in enumerate(data):
            common=dict(session=sid,receipt_wall_ms=1000+i*1000,receipt_mono_ns=i*1_000_000_000)
            raw+=line(dict(version=2,seq=i,kind=kind,raw=body if isinstance(body,str) else json.dumps(body),**common))
            norm+=line(dict(version=1,raw_seq=i,source=meta,payload=p,**common))
        inputs={k:sha(k.encode()) for k in INPUT_NAMES}
        impl=sha(b"".join(k.encode()+b"\0"+inputs[k].encode()+b"\n" for k in INPUT_NAMES))
        prov=dict(version=1,raw_sha256=sha(raw),raw_bytes=len(raw),normalized_prefix_sha256=sha(norm),
                  normalized_prefix_bytes=len(norm),implementation=dict(normalizer_revision=2,implementation_sha256=impl,inputs_sha256=inputs))
        self.raw.write_bytes(raw)
        self.norm.write_bytes(norm+line(dict(version=1,type="normalization_end",input_records=len(data),
                                            mapped_records=len(ids),rejected_records=0,provenance=prov)))

    def result(self):
        r=build(self.raw,self.norm,self.out)
        rows=[json.loads(x) for x in (self.out/"trade_features.jsonl").read_bytes().splitlines()]
        return r,rows

    def test_valid_spot_and_exact_receipt_join(self):
        self.fixture()
        r,rows=self.result()
        self.assertTrue(r["quality_gate"]["development_trade_features_allowed"])
        self.assertEqual([x["raw_seq"] for x in rows],list(range(7)))
        self.assertIsNone(rows[2]["features"]["1s"])
        self.assertEqual(rows[3]["features"]["1s"]["tfi_numerator"],"-100000000000000000")
        self.assertEqual(rows[4]["features"]["1s"]["tfi_numerator"],"100000000000000000")
        self.assertIsNone(rows[5]["features"])

    def test_futures(self):
        self.fixture(market="usdt_perpetual")
        r,_=self.result()
        self.assertTrue(r["quality_gate"]["development_trade_features_allowed"])

    def test_gap_blocks_entire_export(self):
        self.fixture(ids=(10,12,13))
        r,rows=self.result()
        self.assertIn("aggregate_id_discontinuity",r["quality_gate"]["blocking_reasons"])
        self.assertTrue(all(x["features"] is None for x in rows))

    def test_normalized_direction_mismatch(self):
        self.fixture(tamper=True)
        r,rows=self.result()
        self.assertIn("invalid_trade_observation",r["quality_gate"]["blocking_reasons"])
        self.assertTrue(all(x["features"] is None for x in rows))


if __name__=="__main__":
    unittest.main()
