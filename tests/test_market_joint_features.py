import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from market_joint_features import combine, join_rows, feature_rows


def row(seq, *, book=False, ready=True):
    r = dict(version=1, raw_seq=seq, session=1, available_mono_ns=seq*10,
             available_wall_ms=1000, features=None)
    if book:
        r.update(book_state="ready" if ready else "closed", last_applied_raw_seq=seq)
        if ready:
            r["features"] = dict(ofi_1s_fixed8="1", ofi_5s_fixed8=None)
    else:
        r.update(last_trade_receipt_mono_ns=seq*10)
        r["features"] = {"1s": {"tfi_denominator": "10"}, "5s": None, "30s": None}
    return r


class JointTests(unittest.TestCase):
    def test_exact_join_and_closed(self):
        b = [row(1, book=True), row(3, book=True, ready=False)]
        t = [row(i) for i in range(5)]
        result = list(join_rows(b, t, True))
        self.assertEqual([r["raw_seq"] for r in result], [1, 3])
        self.assertEqual(result[0]["last_trade_receipt_mono_ns"], 10)
        self.assertTrue(result[0]["joint_available"])
        self.assertIsNone(result[1]["trade_features"])

    def test_missing_or_wrong_boundary(self):
        b = [row(1, book=True)]
        with self.assertRaises(ValueError):
            list(join_rows(b, [row(0), row(2)], True))
        with self.assertRaises(ValueError):
            list(join_rows(b, [dict(row(1), session=2)], True))

    def test_gate_blocks_both(self):
        r = list(join_rows([row(1, book=True)], [row(1)], False))[0]
        self.assertIsNone(r["book_features"])
        self.assertIsNone(r["trade_features"])
        self.assertFalse(r["joint_available"])

    def fixture(self, root, book, rows, allowed=True):
        root.mkdir()
        data = b"".join((json.dumps(r)+"\n").encode() for r in rows)
        m = dict(version=1, source=dict(venue="binance", symbol="BTCUSDT", market="spot"),
                 raw_sha256="raw", normalized_sha256="norm", rows=len(rows),
                 features_bytes=len(data), features_sha256=hashlib.sha256(data).hexdigest())
        if book:
            m.update(fixed_scale=10**8, ofi_window_ns=[10**9,5*10**9],
                     quality_gate=dict(development_book_features_allowed=allowed))
        else:
            m.update(notional_scale=10**16, notional_unit="USDT",
                     window_ns=[10**9,5*10**9,30*10**9],
                     quality_gate=dict(development_trade_features_allowed=allowed))
        (root/"manifest.json").write_text(json.dumps(m),encoding="utf-8")
        (root/("features.jsonl" if book else "trade_features.jsonl")).write_bytes(data)
        return m

    def test_publish_and_tail_integrity(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d)
            self.fixture(p/"b",True,[row(1,book=True)])
            self.fixture(p/"t",False,[row(i) for i in range(4)])
            r = combine(p/"b",p/"t",p/"out")
            self.assertEqual(r["counts"]["joint_available"],1)
            self.assertEqual(r["counts"]["tfi_1s"],1)
            self.assertFalse(r["trading_ready"])
            f = p/"t"/"trade_features.jsonl"
            f.write_bytes(f.read_bytes().replace(b'"raw_seq": 3',b'"raw_seq": 4'))
            with self.assertRaises(ValueError):
                combine(p/"b",p/"t",p/"bad")
            self.assertFalse((p/"bad"/"manifest.json").exists())

    def test_lineage_mismatch(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d)
            self.fixture(p/"b",True,[row(1,book=True)])
            m = self.fixture(p/"t",False,[row(i) for i in range(2)])
            m["raw_sha256"]="other"
            (p/"t"/"manifest.json").write_text(json.dumps(m),encoding="utf-8")
            with self.assertRaises(ValueError):
                combine(p/"b",p/"t",p/"out")


if __name__ == "__main__":
    unittest.main()
