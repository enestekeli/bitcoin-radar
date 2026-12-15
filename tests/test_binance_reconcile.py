import hashlib
import json
from datetime import date
from pathlib import Path
import sys
import tempfile
import unittest
import zipfile

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from binance_reconcile import reconcile, day_start

DAY=date(2026,12,1)
T=day_start(DAY)


class ReconciliationTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)
        self.archive=self.root/f"BTCUSDT-aggTrades-{DAY}.zip"
        self.checksum=self.root/(self.archive.name+".CHECKSUM")
        self.capture=self.root/"raw.jsonl"

    def reference(self, market="spot", ids=(1,2,3)):
        rows=[]
        for i in ids:
            ts=(T+i*1000)*1000+321 if market=="spot" else T+i*1000
            fields=[str(i),str(100*i),"1",str(i),str(i),str(ts),"false"]
            if market=="spot":
                fields.append("true")
            rows.append(",".join(fields))
        with zipfile.ZipFile(self.archive,"w",zipfile.ZIP_DEFLATED) as z:
            z.writestr(self.archive.name[:-4]+".csv","\n".join(rows)+"\n")
        self.checksum.write_text(hashlib.sha256(self.archive.read_bytes()).hexdigest()+"  "+self.archive.name+"\n",encoding="ascii")

    def raw(self, ids=(1,2,3), market="spot", wrong=None):
        records=[]
        def push(kind,sid,raw):
            i=len(records)
            records.append(dict(version=2,seq=i,kind=kind,session=sid,receipt_wall_ms=T+i*1000,receipt_mono_ns=i*10**9,raw=raw))
        push("run_begin",0,json.dumps(dict(venue="binance",market=market,symbol="BTCUSDT",requested_seconds=60)))
        push("session_begin",1,"")
        for i in ids:
            v=dict(e="aggTrade",s="BTCUSDT",a=i,p=str(100*i if i!=wrong else 101*i),q="1.00000000",f=i,l=i,T=T+i*1000,m=False)
            push("event",1,json.dumps(dict(stream="btcusdt@aggTrade",data=v)))
        push("session_end",1,"time limit")
        end=dict(depth=0,trade=len(ids),old=0,sessions=1,interruptions=0)
        if market!="spot":
            end.update(mark=0,liquidation=0,oi=0,oi_errors=0)
        push("run_end",0,json.dumps(end))
        self.capture.write_text("\n".join(json.dumps(x) for x in records)+"\n",encoding="utf-8")

    def run_compare(self,market="spot",**kw):
        return reconcile(market,DAY,self.archive,self.checksum,[self.capture],**kw)

    def test_exact_microsecond_archive(self):
        self.reference()
        self.raw()
        r=self.run_compare()
        self.assertTrue(r["exact_window_reconciliation"])
        self.assertEqual(r["reference"]["timestamp_unit"],"us")
        self.assertEqual(r["notional_presence_pct"],"100.0000000")
        self.assertEqual(r["minute_metric_version"],2)
        m=r["minute_diagnostics"][0]
        self.assertEqual(m["reference_return_count"],2)
        self.assertGreater(m["reference_realized_variation_bps"],0)

    def test_count_notional_field_and_live_only(self):
        self.reference()
        self.raw((1,1,3,4),wrong=3)
        r=self.run_compare()
        self.assertFalse(r["exact_window_reconciliation"])
        self.assertEqual(r["counts"]["archive_only"],1)
        self.assertEqual(r["counts"]["field_mismatch"],1)
        self.assertEqual(r["counts"]["live_only"],1)
        self.assertEqual(r["live"]["duplicate_identical_rows"],1)
        self.assertEqual(r["missing_notional_usdt"],"200.0000000000000000")
        self.assertEqual(r["field_mismatches"],{"price":1})

    def test_futures_and_explicit_window(self):
        self.reference("usdt_perpetual")
        self.raw((2,),market="usdt_perpetual")
        r=self.run_compare("usdt_perpetual",start_ms=T+2000,end_ms=T+3000)
        self.assertTrue(r["exact_window_reconciliation"])
        self.assertEqual(r["counts"]["reference"],1)

    def test_reference_gap_is_not_green(self):
        self.reference(ids=(1,3))
        self.raw((1,3))
        r=self.run_compare()
        self.assertFalse(r["exact_window_reconciliation"])
        self.assertEqual(r["reference"]["aggregate_id_holes"],1)

    def test_checksum_and_incomplete_rejected(self):
        self.reference()
        self.raw()
        good=self.checksum.read_text()
        self.checksum.write_text("0"*64+"  "+self.archive.name+"\n")
        with self.assertRaises(ValueError):
            self.run_compare()
        self.checksum.write_text(good)
        self.capture.write_text("\n".join(self.capture.read_text().splitlines()[:-1])+"\n")
        with self.assertRaises(ValueError):
            self.run_compare()

    def test_wrong_market_rejected(self):
        self.reference()
        self.raw(market="usdt_perpetual")
        with self.assertRaises(ValueError):
            self.run_compare()


if __name__=="__main__":
    unittest.main()
