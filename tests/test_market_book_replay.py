import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from market_book_replay import build
from verify_normalization import INPUT_NAMES


def line(v):
    return (json.dumps(v, separators=(",", ":")) + "\n").encode()


def sha(b):
    return hashlib.sha256(b).hexdigest()


def snap():
    return {"lastUpdateId":10,"bids":[["99","2"],["98","1"]],"asks":[["101","2"],["102","1"]]}


def delta(u, last, b=(), pu=None, stamp=1000):
    d = dict(e="depthUpdate",s="BTCUSDT",U=u,u=last,E=stamp,b=list(b),a=[])
    if pu is not None:
        d.update(pu=pu,T=stamp)
    return dict(stream="btcusdt@depth@100ms",data=d)


class BookExportTests(unittest.TestCase):
    def setUp(self):
        t = tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        self.base = Path(t.name)
        self.raw = self.base/"raw.jsonl"
        self.norm = self.base/"norm.jsonl"
        self.out = self.base/"out"

    def fixture(self, pre=(), after=(), market="spot", depth=None, interrupted=False, stamps=None):
        meta = dict(venue="binance",market=market,symbol="BTCUSDT",requested_seconds=60)
        summary = dict(depth=len(pre)+len(after) if depth is None else depth,trade=0,old=0,sessions=1,interruptions=int(interrupted))
        if market != "spot":
            summary.update(mark=0,liquidation=0,oi=0,oi_errors=0)
        reason = "interrupted" if interrupted else "time limit"
        end_kind = "session_error" if interrupted else "session_end"
        data = [("run_begin",0,meta,{"type":"run_begin"}),("session_begin",1,"",{"type":"session_begin"})]
        data += [("event",1,d,{"type":"book_delta"}) for d in pre]
        data += [("snapshot",1,snap(),{"type":"book_snapshot"})]
        data += [("event",1,d,{"type":"book_delta"}) for d in after]
        data += [(end_kind,1,reason,{"type":end_kind,"reason":reason}),("run_end",0,summary,{"type":"run_end","raw_summary":summary})]
        raw, norm = b"", b""
        for i,(kind,sid,body,p) in enumerate(data):
            common = dict(session=sid,receipt_wall_ms=1000+i,receipt_mono_ns=stamps[i] if stamps else i*1000)
            raw += line(dict(version=2,seq=i,kind=kind,raw=body if isinstance(body,str) else json.dumps(body),**common))
            norm += line(dict(version=1,raw_seq=i,source=meta,payload=p,**common))
        inputs = {k:sha(k.encode()) for k in INPUT_NAMES}
        impl = sha(b"".join(k.encode()+b"\0"+inputs[k].encode()+b"\n" for k in INPUT_NAMES))
        prov = dict(version=1,raw_sha256=sha(raw),raw_bytes=len(raw),normalized_prefix_sha256=sha(norm),
                    normalized_prefix_bytes=len(norm),implementation=dict(normalizer_revision=2,implementation_sha256=impl,inputs_sha256=inputs))
        self.raw.write_bytes(raw)
        self.norm.write_bytes(norm+line(dict(version=1,type="normalization_end",input_records=len(data),
                                            mapped_records=1+len(pre)+len(after),rejected_records=0,provenance=prov)))
        r = build(self.raw,self.norm,self.out,top=2)
        return r,[json.loads(l) for l in (self.out/"books.jsonl").read_bytes().splitlines()]

    def test_buffered_data_not_backdated(self):
        r, rows = self.fixture(pre=[delta(10,11,[["99","3"]]),delta(12,12,[["99","4"]])],
                               after=[delta(13,13)])
        self.assertTrue(r["replay_checks_passed"])
        self.assertEqual([x["state"] for x in rows],["warming_up","warming_up","warming_up","ready","ready","closed","closed"])
        self.assertEqual(rows[3]["raw_seq"],4)
        self.assertEqual(rows[3]["last_applied_raw_seq"],3)
        self.assertEqual(rows[3]["available_mono_ns"],4000)
        self.assertEqual(rows[3]["bids_fixed8"][0],[9900000000,400000000])
        self.assertIsNone(rows[2]["bids_fixed8"])

    def test_anchor_without_bridge_and_old_do_not_refresh(self):
        r, rows = self.fixture(after=[delta(10,10),delta(11,11),delta(11,11)],depth=1)
        self.assertTrue(r["replay_checks_passed"])
        self.assertEqual(rows[1]["state"],"warming_up")
        self.assertEqual(rows[2]["state"],"warming_up")
        self.assertEqual(rows[4]["last_applied_raw_seq"],rows[3]["raw_seq"])

    def test_gap_invalidates_without_recovery(self):
        r, rows = self.fixture(after=[delta(11,11),delta(13,13),delta(14,14)],depth=1,interrupted=True)
        self.assertFalse(r["replay_checks_passed"])
        self.assertEqual([x["state"] for x in rows[2:5]],["ready","invalid","invalid"])
        self.assertIsNone(rows[3]["bids_fixed8"])

    def test_unknown_tail_not_usable(self):
        r, rows = self.fixture(after=[delta(11,11,[["99","0"],["97","1"]])])
        self.assertEqual(rows[2]["state"],"uncovered")
        self.assertFalse(r["some_ready_books"])

    def test_futures_bridge_and_previous_id(self):
        r, rows = self.fixture(pre=[delta(9,10,pu=8)],after=[delta(14,16,pu=10)],market="usdt_perpetual")
        self.assertTrue(r["replay_checks_passed"])
        self.assertEqual(rows[2]["state"],"ready")
        self.assertEqual(rows[3]["update_id"],16)

    def test_invalid_timestamp_not_accepted(self):
        r, rows = self.fixture(after=[delta(11,11,stamp=9000)],depth=0)
        self.assertFalse(r["replay_checks_passed"])
        self.assertEqual(rows[2]["reason"],"depth_timestamp_invalid")

    def test_stale_buffer_not_refreshed_by_snapshot(self):
        r, rows = self.fixture(pre=[delta(10,11)],stamps=[0,1000,2000,3_000_000_000,3_000_001_000,3_000_002_000])
        self.assertEqual(rows[2]["state"],"stale")
        self.assertFalse(r["some_ready_books"])

    def test_no_overwrite_and_lineage(self):
        self.fixture(after=[delta(11,11)])
        with self.assertRaises(ValueError):
            build(self.raw,self.norm,self.out,top=2)
        self.norm.write_bytes(b"{}\n")
        with self.assertRaises(ValueError):
            build(self.raw,self.norm,self.base/"bad",top=2)


if __name__ == "__main__":
    unittest.main()
