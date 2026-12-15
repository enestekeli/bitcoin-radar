import json
from pathlib import Path
import tempfile
import unittest
from scripts.rust_capture_audit import audit, AuditError


class RustCaptureAuditTests(unittest.TestCase):
    def fixture(self):
        raw = [
            ("run_begin", 0, {"venue":"binance","market":"spot","symbol":"BTCUSDT","requested_seconds":60}),
            ("session_begin", 1, ""),
            ("event", 1, {"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","s":"BTCUSDT","U":2,"u":2}}),
            ("snapshot", 1, {"lastUpdateId":1,"bids":[],"asks":[]}),
            ("event", 1, {"stream":"btcusdt@aggTrade","data":{"e":"aggTrade","s":"BTCUSDT","a":1}}),
            ("session_end", 1, "time limit"),
            ("run_end", 0, {"depth":1,"trade":1,"old":0,"sessions":1,"interruptions":0}),
        ]
        return [dict(version=2,seq=i,kind=k,session=s,receipt_wall_ms=1000+i,
                     receipt_mono_ns=i,raw=r if isinstance(r,str) else json.dumps(r))
                for i,(k,s,r) in enumerate(raw)]

    def run_audit(self, rows, newline=True):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/"capture.jsonl"
            data = "\n".join(map(json.dumps,rows)) + ("\n" if newline else "")
            path.write_bytes(data.encode())
            return audit(path)

    def test_complete_and_hash(self):
        r=self.run_audit(self.fixture())
        self.assertTrue(r["structural_complete"])
        self.assertTrue(r["accepted_market_present"])
        self.assertEqual(r["records"],7)
        self.assertEqual(len(r["sha256"]),64)

    def test_missing_or_truncated_terminal(self):
        with self.assertRaises(AuditError):
            self.run_audit(self.fixture()[:-1])
        with self.assertRaises(AuditError):
            self.run_audit(self.fixture(),False)

    def test_sequence_and_clock(self):
        rows=self.fixture();rows[3]["seq"]=9
        with self.assertRaises(AuditError):
            self.run_audit(rows)
        rows=self.fixture();rows[3]["receipt_mono_ns"]=0
        with self.assertRaises(AuditError):
            self.run_audit(rows)

    def test_wrong_session_and_summary(self):
        rows=self.fixture();rows[3]["session"]=2
        with self.assertRaises(AuditError):
            self.run_audit(rows)
        rows=self.fixture();summary=json.loads(rows[-1]["raw"]);summary["trade"]=9;rows[-1]["raw"]=json.dumps(summary)
        with self.assertRaises(AuditError):
            self.run_audit(rows)

    def test_bad_payload_count_and_interrupted_session(self):
        rows=self.fixture();rows[4]["raw"]="not JSON"
        rows[5]["kind"]="session_error";rows[5]["raw"]="interrupted"
        rows[-1]["raw"]=json.dumps(dict(depth=1,trade=0,old=0,sessions=1,interruptions=1))
        r=self.run_audit(rows)
        self.assertEqual(r["record_counts"]["malformed_payload"],1)
        self.assertEqual(r["collector_summary"]["interruptions"],1)
        self.assertFalse(r["accepted_market_present"])

    def test_okx_frame_counts(self):
        rows=self.fixture()
        rows[0]["raw"]=json.dumps(dict(venue="okx",market="spot",symbol="BTC-USDT",requested_seconds=60))
        rows[2]["raw"]=json.dumps({"arg":{"channel":"books5","instId":"BTC-USDT"},"data":[{}]})
        rows[3]["kind"]="event"
        rows[3]["raw"]="pong"
        rows[4]["raw"]=json.dumps({"arg":{"channel":"trades","instId":"BTC-USDT"},"data":[{},{}]})
        r=self.run_audit(rows)
        self.assertEqual(r["record_counts"]["raw_control"],1)
        self.assertEqual(r["record_counts"]["raw_trade"],1)
        self.assertTrue(r["accepted_market_present"])

    def test_bybit_market_frames(self):
        rows=self.fixture()
        rows[0]["raw"]=json.dumps(dict(venue="bybit",market="spot",symbol="BTCUSDT",requested_seconds=60))
        rows[2]["raw"]=json.dumps({"topic":"orderbook.1.BTCUSDT","type":"snapshot","data":{"s":"BTCUSDT"}})
        rows[3]["kind"]="event"
        rows[3]["raw"]=json.dumps({"op":"subscribe","success":True})
        rows[4]["raw"]=json.dumps({"topic":"publicTrade.BTCUSDT","type":"snapshot","data":[{"s":"BTCUSDT"},{"s":"BTCUSDT"}]})
        r=self.run_audit(rows)
        self.assertEqual(r["record_counts"]["raw_control"],1)
        self.assertEqual(r["record_counts"]["raw_trade"],1)
        self.assertTrue(r["accepted_market_present"])

    def test_coinbase_anchor_not_counted_as_trade(self):
        rows=self.fixture()
        rows[0]["raw"]=json.dumps(dict(venue="coinbase",market="spot",symbol="BTC-USD",requested_seconds=60))
        rows[2]["raw"]=json.dumps({"type":"ticker","product_id":"BTC-USD"})
        rows[3]["kind"]="event"
        rows[3]["raw"]=json.dumps({"type":"last_match","product_id":"BTC-USD","trade_id":1})
        rows[4]["raw"]=json.dumps({"type":"match","product_id":"BTC-USD","trade_id":2})
        r=self.run_audit(rows)
        self.assertEqual(r["record_counts"]["raw_control"],1)
        self.assertEqual(r["record_counts"]["raw_trade"],1)
        self.assertTrue(r["accepted_market_present"])

    def test_kraken_trade_batches_and_controls(self):
        rows=self.fixture()
        rows[0]["raw"]=json.dumps(dict(venue="kraken",market="spot",symbol="BTC/USD",requested_seconds=60))
        rows[2]["raw"]=json.dumps({"channel":"ticker","type":"snapshot","data":[{"symbol":"BTC/USD"}]})
        rows[3]["kind"]="event"
        rows[3]["raw"]=json.dumps({"channel":"heartbeat"})
        rows[4]["raw"]=json.dumps({"channel":"trade","type":"update","data":[{"symbol":"BTC/USD","trade_id":1},{"symbol":"BTC/USD","trade_id":2}]})
        r=self.run_audit(rows)
        self.assertEqual(r["record_counts"]["raw_control"],1)
        self.assertEqual(r["record_counts"]["raw_trade"],1)
        self.assertTrue(r["accepted_market_present"])
        rows[4]["raw"]=rows[4]["raw"].replace('"update"','"snapshot"')
        with self.assertRaises(AuditError):
            self.run_audit(rows)

    def test_futures_mark_not_depth_and_liquidation_optional(self):
        rows=self.fixture()
        rows[0]["raw"]=json.dumps(dict(venue="binance",market="usdt_perpetual",symbol="BTCUSDT",requested_seconds=60))
        rows[2]["raw"]=json.dumps({"stream":"btcusdt@markPrice@1s","data":{"e":"markPriceUpdate","s":"BTCUSDT","st":1}})
        rows[3]["kind"]="event"
        rows[3]["raw"]=json.dumps({"stream":"btcusdt@forceOrder","data":{"e":"forceOrder","o":{"s":"BTCUSDT"}}})
        rows[4]["raw"]=json.dumps({"stream":"btcusdt@aggTrade","data":{"e":"aggTrade","s":"BTCUSDT","a":1}})
        rows[-1]["raw"]=json.dumps(dict(depth=0,trade=1,old=0,sessions=1,interruptions=0,mark=1,liquidation=1))
        r=self.run_audit(rows)
        self.assertTrue(r["accepted_market_present"])
        self.assertEqual(r["record_counts"]["raw_mark"],1)
        rows[2]["raw"]=rows[2]["raw"].replace('"st": 1','"st": 2')
        with self.assertRaises(AuditError):
            self.run_audit(rows)

    def test_extended_futures_depth_and_oi(self):
        rows=self.fixture()
        rows[0]["raw"]=json.dumps(dict(venue="binance",market="usdt_perpetual",symbol="BTCUSDT",requested_seconds=60))
        rows[2]["raw"]=json.dumps({"stream":"btcusdt@markPrice@1s","data":{"e":"markPriceUpdate","s":"BTCUSDT"}})
        rows[3]["kind"]="event"
        rows[3]["raw"]=json.dumps({"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","s":"BTCUSDT","U":11,"u":12,"pu":10}})
        rows[4]["raw"]=json.dumps({"stream":"btcusdt@aggTrade","data":{"e":"aggTrade","s":"BTCUSDT","a":1}})
        def record(kind,raw):
            return dict(rows[4],kind=kind,raw=raw)
        rows[5:5]=[record("oi",json.dumps(dict(symbol="BTCUSDT",openInterest="10.25",time=1000))),
                   record("oi_error","unavailable_or_invalid")]
        for i,r in enumerate(rows):
            r.update(seq=i,receipt_mono_ns=i,receipt_wall_ms=1000+i)
        summary=dict(depth=1,trade=1,old=0,sessions=1,interruptions=0,mark=1,liquidation=0,oi=1,oi_errors=1)
        rows[-1]["raw"]=json.dumps(summary)
        r=self.run_audit(rows)
        self.assertTrue(r["accepted_market_present"])
        self.assertEqual(r["record_counts"]["raw_oi"],1)
        summary["oi_errors"]=0
        rows[-1]["raw"]=json.dumps(summary)
        with self.assertRaises(AuditError):
            self.run_audit(rows)

    def test_okx_swap_counters_and_market_separation(self):
        rows=self.fixture()
        rows[0]["raw"]=json.dumps(dict(venue="okx",market="usdt_perpetual",symbol="BTC-USDT-SWAP",requested_seconds=60))
        rows[2]["raw"]=json.dumps({"arg":{"channel":"books5","instId":"BTC-USDT-SWAP"},"data":[{}]})
        rows[3]["kind"]="event"
        rows[3]["raw"]=json.dumps({"arg":{"channel":"mark-price","instId":"BTC-USDT-SWAP"},"data":[{"instId":"BTC-USDT-SWAP"}]})
        rows[4]["raw"]=json.dumps({"arg":{"channel":"trades","instId":"BTC-USDT-SWAP"},"data":[{"instId":"BTC-USDT-SWAP"}]})
        extra=[]
        for channel,symbol in [("funding-rate","BTC-USDT-SWAP"),("open-interest","BTC-USDT-SWAP"),("index-tickers","BTC-USDT")]:
            extra.append(dict(rows[4],raw=json.dumps({"arg":{"channel":channel,"instId":symbol},"data":[{"instId":symbol}]})))
        rows[5:5]=extra
        for i,r in enumerate(rows):
            r.update(seq=i,receipt_mono_ns=i,receipt_wall_ms=1000+i)
        rows[-1]["raw"]=json.dumps(dict(depth=1,trade=1,old=0,sessions=1,interruptions=0,mark=1,liquidation=0,oi=1,oi_errors=0,funding=1,index=1))
        r=self.run_audit(rows)
        self.assertTrue(r["accepted_market_present"])
        self.assertEqual(r["record_counts"]["raw_funding"],1)
        rows[2]["raw"]=rows[2]["raw"].replace("BTC-USDT-SWAP","BTC-USDT")
        with self.assertRaises(AuditError):
            self.run_audit(rows)

    def test_bybit_perpetual_partial_ticker_and_liquidation(self):
        rows=self.fixture()
        rows[0]["raw"]=json.dumps(dict(venue="bybit",market="usdt_perpetual",symbol="BTCUSDT",requested_seconds=60))
        rows[2]["raw"]=json.dumps({"topic":"orderbook.1.BTCUSDT","type":"snapshot","data":{"s":"BTCUSDT"}})
        rows[3]["kind"]="event"
        rows[3]["raw"]=json.dumps({"topic":"tickers.BTCUSDT","type":"snapshot","data":{"symbol":"BTCUSDT","markPrice":"100","indexPrice":"99","fundingRate":"0.001","openInterest":"20"}})
        rows[4]["raw"]=json.dumps({"topic":"publicTrade.BTCUSDT","type":"snapshot","data":[{"s":"BTCUSDT"}]})
        rows[5:5]=[dict(rows[4],raw=json.dumps({"topic":"tickers.BTCUSDT","type":"delta","data":{"symbol":"BTCUSDT","openInterest":"21"}})),
                   dict(rows[4],raw=json.dumps({"topic":"allLiquidation.BTCUSDT","type":"snapshot","data":[{"s":"BTCUSDT"}]}))]
        for i,r in enumerate(rows):
            r.update(seq=i,receipt_mono_ns=i,receipt_wall_ms=1000+i)
        summary=dict(depth=1,trade=1,old=0,sessions=1,interruptions=0,mark=1,liquidation=1,oi=2,oi_errors=0,funding=1,index=1)
        rows[-1]["raw"]=json.dumps(summary)
        report=self.run_audit(rows)
        self.assertEqual(report["record_counts"]["raw_mark"],1)
        self.assertEqual(report["record_counts"]["raw_oi"],2)
        self.assertTrue(report["accepted_market_present"])
        summary["mark"]=2
        rows[-1]["raw"]=json.dumps(summary)
        with self.assertRaises(AuditError):
            self.run_audit(rows)

    def test_hyperliquid_context_and_collateral_identity(self):
        rows=self.fixture()
        rows[0]["raw"]=json.dumps(dict(venue="hyperliquid",market="usdc_collateral_perpetual",symbol="BTC",requested_seconds=60))
        rows[2]["raw"]=json.dumps({"channel":"l2Book","data":{"coin":"BTC","time":1000,"levels":[[],[]]}})
        rows[3]["kind"]="event"
        rows[3]["raw"]=json.dumps({"channel":"activeAssetCtx","data":{"coin":"BTC","ctx":{"markPx":"100","oraclePx":"99","funding":"-0.00001","openInterest":"123"}}})
        rows[4]["raw"]=json.dumps({"channel":"trades","data":[{"coin":"BTC","time":1000,"tid":1}]})
        rows[-1]["raw"]=json.dumps(dict(depth=1,trade=1,old=0,sessions=1,interruptions=0,mark=1,liquidation=0,oi=1,oi_errors=0,funding=1,index=1))
        report=self.run_audit(rows)
        self.assertTrue(report["accepted_market_present"])
        self.assertEqual(report["record_counts"]["raw_oi"],1)
        rows[0]["raw"]=rows[0]["raw"].replace("usdc_collateral_perpetual","usdt_perpetual")
        with self.assertRaises(AuditError):
            self.run_audit(rows)

    def test_deribit_catalog_summary_and_oi_delay(self):
        rows=self.fixture()
        rows[0]["raw"]=json.dumps(dict(venue="deribit",market="btc_settled_options",symbol="BTC",requested_seconds=60))
        name="BTC-25DEC26-100000-C"
        rows[2].update(kind="option_catalog",raw=json.dumps(dict(jsonrpc="2.0",result=[dict(instrument_name=name,base_currency="BTC",settlement_currency="BTC",kind="option",expiration_timestamp=2000)])))
        rows[3].update(kind="option_chain",raw=json.dumps(dict(jsonrpc="2.0",result=[dict(instrument_name=name,base_currency="BTC",mark_price=0.1,mark_iv=40,open_interest=123)])))
        del rows[4]
        for i,r in enumerate(rows):
            r.update(seq=i,receipt_mono_ns=i,receipt_wall_ms=1000+i)
        summary=dict(depth=0,trade=0,old=0,sessions=1,interruptions=0,option_catalog=1,option_chain=1,option_rows=1,oi_delay_seconds=28800)
        rows[-1]["raw"]=json.dumps(summary)
        self.assertTrue(self.run_audit(rows)["accepted_market_present"])
        summary["oi_delay_seconds"]=0
        rows[-1]["raw"]=json.dumps(summary)
        with self.assertRaises(AuditError):
            self.run_audit(rows)


if __name__ == "__main__":
    unittest.main()
