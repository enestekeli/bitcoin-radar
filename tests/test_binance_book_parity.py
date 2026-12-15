import json
from pathlib import Path
import sys
import tempfile
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from binance_book_parity import run,URL,FUTURES_URL

def snap(i,b=None,a=None):
    return {"lastUpdateId":i,"bids":b or [["99","2"],["98","1"],["97","1"]],
            "asks":a or [["101","2"],["102","1"],["103","1"]]}

def diff(u,v,b=None,a=None):
    return {"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","s":"BTCUSDT","U":u,"u":v,"b":b or [],"a":a or []}}

class ParityTests(unittest.TestCase):
    def setUp(self):
        t=tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        self.cap=Path(t.name)/"raw.jsonl"
        self.ref=Path(t.name)/"ref.jsonl"

    def fixture(self,events,refs,anchor=None,pre=(),market="spot"):
        rows=[]
        def add(kind,sid,raw):
            i=len(rows)
            rows.append(dict(version=2,seq=i,kind=kind,session=sid,receipt_wall_ms=1000+i,receipt_mono_ns=i*1000,raw=raw))
        add("run_begin",0,json.dumps(dict(venue="binance",market=market,symbol="BTCUSDT",requested_seconds=60)))
        add("session_begin",1,"")
        for x in pre:
            add("event",1,json.dumps(x))
        add("snapshot",1,json.dumps(anchor or snap(10)))
        for x in events:
            add("event",1,json.dumps(x))
        add("session_end",1,"time limit")
        summary=dict(depth=len(events)+len(pre),trade=0,old=0,sessions=1,interruptions=0)
        if market!="spot":
            summary.update(mark=0,liquidation=0,oi=0,oi_errors=0)
        add("run_end",0,json.dumps(summary))
        self.cap.write_text("\n".join(json.dumps(r) for r in rows)+"\n",encoding="utf-8")
        data=[]
        for i,r in enumerate(refs):
            data.append(dict(version=1,probe=i,source="binance",market=market,symbol="BTCUSDT",url=URL if market=="spot" else FUTURES_URL,
                http_status=200 if r else 429,error=None if r else "rate limit",raw=json.dumps(r) if r else None))
        self.ref.write_text("\n".join(json.dumps(r) for r in data)+"\n",encoding="utf-8")
        return run(self.cap,self.ref,2,market)

    def test_exact_and_mismatch(self):
        r=self.fixture([diff(11,11,[["99","3"]]),diff(12,12)],
                       [snap(11,[["99","3"],["98","1"]]),snap(12)])
        self.assertEqual(r["checkpoint_status_counts"],{"exact_match":1,"exact_mismatch":1})
        self.assertTrue(r["any_mismatch"])

    def test_partial_never_exact(self):
        r=self.fixture([diff(11,15,[["99","3"]])],[snap(12),snap(10),None])
        self.assertEqual(r["checkpoint_status_counts"],{"partial_consistent":1,"anchor_only":1,"probe_failed":1})
        self.assertFalse(r["some_exact_comparison"])
        self.assertIsNone(r["exact_match_ratio"])

    def test_gap_and_unaligned(self):
        r=self.fixture([diff(12,13)],[snap(13)])
        self.assertEqual(r["replay"]["sequence_gaps"],1)
        self.assertEqual(r["checkpoint_status_counts"],{"not_aligned":1})

    def test_unknown_tail_not_pass(self):
        r=self.fixture([diff(11,11,[["99","0"],["98","0"]])],[snap(11,[["97","1"],["96","1"]])])
        self.assertEqual(r["checkpoint_status_counts"],{"insufficient_coverage":1})

    def test_buffered_bridge(self):
        r=self.fixture([diff(12,12)],[snap(11,[["99","3"],["98","1"]])],pre=[diff(10,11,[["99","3"]])])
        self.assertEqual(r["checkpoint_status_counts"],{"exact_match":1})

    def test_futures_bridge_and_noncontiguous_global_ids(self):
        def fd(u,last,pu):
            d=diff(u,last)
            d["data"]["pu"]=pu
            return d
        r=self.fixture([fd(9,10,8),fd(14,16,10)],[snap(10),snap(15),snap(16)],market="usdt_perpetual")
        self.assertEqual(r["checkpoint_status_counts"],{"anchor_only":1,"not_aligned":1,"exact_match":1})
        self.assertEqual(r["replay"]["applied_deltas"],2)

    def test_futures_pu_gap(self):
        d=diff(9,11);d["data"]["pu"]=8
        e=diff(13,15);e["data"]["pu"]=12
        r=self.fixture([d,e],[snap(15)],market="usdt_perpetual")
        self.assertEqual(r["replay"]["sequence_gaps"],1)
        self.assertFalse(r["some_exact_comparison"])

    def test_invalid_cross_no_partial_success(self):
        r=self.fixture([diff(11,15,[["102","3"]])],[snap(12)])
        self.assertEqual(r["replay"]["invalid_book_after_delta"],1)
        self.assertEqual(r["checkpoint_status_counts"],{"not_aligned":1})

if __name__=="__main__":
    unittest.main()
