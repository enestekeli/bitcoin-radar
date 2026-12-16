import hashlib
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from market_dataset import build, inspect, exact_decimal
from verify_normalization import INPUT_NAMES


def sha(b):
    return hashlib.sha256(b).hexdigest()


def line(v):
    return (json.dumps(v,separators=(",",":"))+"\n").encode()


class DecimalTests(unittest.TestCase):
    def test_exact_projection(self):
        self.assertEqual(exact_decimal("100.000000001"),"100.000000001")
        self.assertEqual(exact_decimal("1e-18"),"0.000000000000000001")
        self.assertIsNone(exact_decimal("1e-19"))
        self.assertIsNone(exact_decimal("100000000000000000000"))
        self.assertEqual(exact_decimal("1.000000000000000000000"),"1.000000000000000000000")
        for v in ("NaN","0","-1","1e99999",1.0):
            with self.assertRaises(ValueError):
                exact_decimal(v)


@unittest.skipUnless(importlib.util.find_spec("duckdb") and importlib.util.find_spec("polars"),"install requirements-research.txt")
class DatasetTests(unittest.TestCase):
    def setUp(self):
        t=tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        self.root=Path(t.name)

    def fixture(self,trades=True,rejected=False):
        meta=dict(venue="binance",market="spot",symbol="BTCUSDT",requested_seconds=60)
        row=dict(price="100.000000001",quantity="0.01",trade_id="12345678901234567890",
                 exchange_time_ms=1001,source_time=1001,side="buy",side_role="maker",taker_side="sell",
                 price_unit="USDT_per_BTC",quantity_unit="BTC")
        p=dict(type="trade_batch",rows=[row,dict(row,trade_id="2",quantity="1e-19")]) if trades else dict(type="control")
        if rejected:
            p=dict(type="rejected")
        records=[("run_begin",0,json.dumps(meta),{"type":"run_begin"}),
                 ("session_begin",1,"",{"type":"session_begin"}),
                 ("event",1,"{}",p),
                 ("session_end",1,"time limit",{"type":"session_end","reason":"time limit"}),
                 ("run_end",0,"{}",{"type":"run_end","raw_summary":{}})]
        r=b"";n=b""
        for i,(kind,sid,raw,payload) in enumerate(records):
            common=dict(session=sid,receipt_wall_ms=1000+i,receipt_mono_ns=i)
            r+=line(dict(version=2,seq=i,kind=kind,raw=raw,**common))
            n+=line(dict(version=1,raw_seq=i,source=meta,payload=payload,**common))
        inputs={k:sha(k.encode()) for k in INPUT_NAMES}
        implementation=sha(b"".join(k.encode()+b"\0"+inputs[k].encode()+b"\n" for k in INPUT_NAMES))
        terminal=dict(version=1,type="normalization_end",input_records=5,mapped_records=1-int(rejected),rejected_records=int(rejected),
                      provenance=dict(version=1,raw_sha256=sha(r),raw_bytes=len(r),
                        normalized_prefix_sha256=sha(n),normalized_prefix_bytes=len(n),
                        implementation=dict(normalizer_revision=2,implementation_sha256=implementation,inputs_sha256=inputs)))
        raw=self.root/"raw.jsonl";norm=self.root/"norm.jsonl"
        raw.write_bytes(r);norm.write_bytes(n+line(terminal))
        return raw,norm

    def test_build_query_and_inspect(self):
        import duckdb
        raw,norm=self.fixture()
        out=self.root/"dataset"
        m=build(raw,norm,out)
        self.assertEqual((m["observations"],m["trades"]),(5,2))
        self.assertEqual(inspect(out),m)
        self.assertEqual(m["trade_groups"][0]["quantity_outside_decimal"],1)
        con=duckdb.connect(str(out/"market.duckdb"),read_only=True)
        try:
            rows=con.execute("SELECT trade_id,price_text,quantity_text,quantity_decimal FROM trades ORDER BY row_index").fetchall()
            self.assertEqual(rows[0][:3],("12345678901234567890","100.000000001","0.01"))
            self.assertEqual(str(rows[0][3]),"0.010000000000000000")
            self.assertEqual(rows[1][2: ],("1e-19",None))
            stored=b"".join(x[0] for x in con.execute("SELECT normalized_line FROM observations ORDER BY raw_seq").fetchall())
            self.assertEqual(stored,b"".join(norm.read_bytes().splitlines(keepends=True)[:-1]))
        finally:
            con.close()
        with self.assertRaises(FileExistsError):
            build(raw,norm,out)
        with (out/"trades.parquet").open("ab") as f:
            f.write(b"x")
        with self.assertRaises(ValueError):
            inspect(out)

    def test_no_trades(self):
        raw,norm=self.fixture(trades=False)
        out=self.root/"empty"
        self.assertEqual(build(raw,norm,out)["trades"],0)
        self.assertEqual(inspect(out)["trade_groups"],[])

    def test_rejected_and_tampered(self):
        raw,norm=self.fixture(rejected=True)
        out=self.root/"reject"
        with self.assertRaises(ValueError):
            build(raw,norm,out)
        self.assertFalse(out.exists())
        raw,norm=self.fixture()
        norm.write_bytes(norm.read_bytes().replace(b"100.000000001",b"101.000000001"))
        with self.assertRaises(ValueError):
            build(raw,norm,out)
        self.assertFalse(out.exists())


if __name__=="__main__":
    unittest.main()
