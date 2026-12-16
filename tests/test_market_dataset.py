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

    def fixture(self,trades=True,rejected=False,extra=(),venue='binance',market='spot'):
        meta=dict(venue=venue,market=market,symbol="BTCUSDT",requested_seconds=60)
        row=dict(price="100.000000001",quantity="0.01",trade_id="12345678901234567890",
                 exchange_time_ms=1001,source_time=1001,side="buy",side_role="maker",taker_side="sell",
                 price_unit="USDT_per_BTC",quantity_unit="BTC")
        p=dict(type="trade_batch",rows=[row,dict(row,trade_id="2",quantity="1e-19")]) if trades else dict(type="control")
        if rejected:
            p=dict(type="rejected")
        records=[("run_begin",0,json.dumps(meta),{"type":"run_begin"}),
                 ("session_begin",1,"",{"type":"session_begin"}),
                 ("event",1,"{}",p),
                 *[("event",1,"{}",x) for x in extra],
                 ("session_end",1,"time limit",{"type":"session_end","reason":"time limit"}),
                 ("run_end",0,"{}",{"type":"run_end","raw_summary":{}})]
        r=b"";n=b""
        for i,(kind,sid,raw,payload) in enumerate(records):
            common=dict(session=sid,receipt_wall_ms=1000+i,receipt_mono_ns=i)
            r+=line(dict(version=2,seq=i,kind=kind,raw=raw,**common))
            n+=line(dict(version=1,raw_seq=i,source=meta,payload=payload,**common))
        inputs={k:sha(k.encode()) for k in INPUT_NAMES}
        implementation=sha(b"".join(k.encode()+b"\0"+inputs[k].encode()+b"\n" for k in INPUT_NAMES))
        terminal=dict(version=1,type="normalization_end",input_records=len(records),mapped_records=1-int(rejected)+len(extra),rejected_records=int(rejected),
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

    def test_book_metrics_quote_liquidation_projection(self):
        import duckdb
        units=dict(price_unit="USDT_per_BTC",quantity_unit="contract")
        book=dict(type="book_delta",exchange_time_ms=None,coverage="incremental_not_book",
                  sequence={"first":10,"last":11},bids=[dict(price="100",quantity="0",order_count=None)],asks=[],**units)
        empty=dict(book,bids=[],sequence={"last":12})
        snap=dict(book,type="book_snapshot",coverage="source_visible_levels",bids=[dict(price="99",quantity="2",order_count=3)])
        quote=dict(type="quote",bid="99",ask="101",bid_size=None,ask_size="0",exchange_time_ms=1000,time_role="last_trade",**units)
        metric=dict(type="derivative_metrics",price_unit="USDT_per_BTC",reference_kind="index",
                    mark_price="100.0000000000000000001",index_or_oracle_price="100",funding_rate_fraction="-0.0001",
                    open_interest="0",open_interest_unit="contract",funding_period_seconds=None,next_funding_ms=2000,
                    exchange_time_ms=1000)
        oi=dict(type="derivative_metrics",open_interest="1.5",open_interest_unit="BTC",exchange_time_ms=2000)
        sampled=dict(type="liquidation_batch",coverage="sampled",rows=[dict(side="sell",side_role="order",
                    exchange_time_ms=1000,order_quantity="2",filled_quantity="0",last_fill_quantity="0",order_price="100",average_price="0",**units)])
        position=dict(type="liquidation_batch",coverage="provider_all_liquidation_channel",rows=[dict(side="buy",side_role="position",
                    exchange_time_ms=1001,filled_quantity="3",bankruptcy_price="98",**units)])
        raw,norm=self.fixture(extra=[book,empty,snap,quote,metric,oi,sampled,position])
        out=self.root/"all"
        m=build(raw,norm,out)
        self.assertEqual(m["projection_counts"],dict(book_frames=3,book_levels=2,quotes=1,derivative_metrics=2,liquidations=2))
        self.assertEqual(m["projection_summary"]["derivative_metrics"]["mark_price_outside_decimal"],1)
        self.assertEqual(m["projection_summary"]["quotes"]["bid_size_outside_decimal"],0)
        self.assertEqual(inspect(out),m)
        con=duckdb.connect(str(out/"market.duckdb"),read_only=True)
        try:
            self.assertEqual(con.execute("SELECT quantity_decimal FROM book_levels ORDER BY raw_seq").fetchone()[0],0)
            self.assertEqual(con.execute("SELECT bid_count,ask_count FROM book_frames ORDER BY raw_seq").fetchall(),[(1,0),(0,0),(1,0)])
            metrics=con.execute("SELECT funding_rate_fraction_text,funding_period_seconds,open_interest_unit,mark_price_decimal FROM derivative_metrics ORDER BY raw_seq").fetchall()
            self.assertEqual(metrics,[("-0.0001",None,"contract",None),(None,None,"BTC",None)])
            self.assertEqual(con.execute("SELECT side_role,order_price_text,bankruptcy_price_text FROM liquidations ORDER BY raw_seq").fetchall(),[("order","100",None),("position",None,"98")])
        finally:
            con.close()

    def test_snapshot_zero_rejected(self):
        book=dict(type="book_snapshot",exchange_time_ms=None,coverage="source_visible_levels",sequence=None,
                  price_unit="USD_per_BTC",quantity_unit="BTC",bids=[dict(price="100",quantity="0")],asks=[])
        raw,norm=self.fixture(extra=[book])
        out=self.root/"invalid"
        with self.assertRaises(ValueError):
            build(raw,norm,out)
        self.assertFalse((out/"manifest.json").exists())

    def test_catalog_union_and_filters(self):
        from market_catalog import build as catalog_build, inspect as catalog_inspect, export
        import duckdb
        a=self.root/"a"
        b=self.root/"b's dataset"
        build(*self.fixture(),a)
        build(*self.fixture(venue="bybit",market="usdt_perpetual"),b)
        cat=self.root/"catalog.json"
        m=catalog_build(cat,[b,a])
        self.assertEqual(catalog_inspect(cat)[0],m)
        self.assertEqual(len(m["captures"]),2)
        out=self.root/"export"
        self.assertEqual(export(cat,"trades",out)["rows"],4)
        con=duckdb.connect()
        try:
            rows=con.execute("SELECT venue,market,count(*),count(DISTINCT raw_seq),count(DISTINCT capture_id) FROM read_parquet(?) GROUP BY venue,market ORDER BY venue",[str(out/"data.parquet")]).fetchall()
            self.assertEqual(rows,[("binance","spot",2,1,1),("bybit","usdt_perpetual",2,1,1)])
            self.assertEqual(con.execute("SELECT count(DISTINCT capture_id),count(DISTINCT receipt_mono_ns),count(DISTINCT trade_id) FROM read_parquet(?)",[str(out/"data.parquet")]).fetchone(),(2,1,2))
        finally:
            con.close()
        self.assertEqual(export(cat,"trades",self.root/"filtered",venue="bybit")["rows"],2)
        self.assertEqual(export(cat,"book_frames",self.root/"empty-export")["rows"],0)
        with self.assertRaises(ValueError):
            export(cat,"trades",self.root/"capped",max_rows=3)
        self.assertFalse((self.root/"capped").exists())
        with self.assertRaises(ValueError):
            export(cat,"trades",self.root/"unknown",venue="missing")
        with self.assertRaises(FileExistsError):
            export(cat,"trades",out)
        with self.assertRaises(FileExistsError):
            catalog_build(cat,[a,b])

    def test_catalog_duplicates_and_changed_input(self):
        from market_catalog import build as catalog_build, inspect as catalog_inspect, export
        a=self.root/"a"
        b=self.root/"b"
        raw,norm=self.fixture()
        build(raw,norm,a)
        build(raw,norm,b)
        cat=self.root/"catalog.json"
        with self.assertRaises(ValueError):
            catalog_build(cat,[a,b])
        self.assertFalse(cat.exists())
        catalog_build(cat,[a])
        with (a/"manifest.json").open("ab") as f:
            f.write(b"\n")
        with self.assertRaises(ValueError):
            catalog_inspect(cat)
        with self.assertRaises(ValueError):
            export(cat,"trades",self.root/"bad")
        self.assertFalse((self.root/"bad").exists())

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
