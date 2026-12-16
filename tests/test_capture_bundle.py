import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from capture_bundle import run_bundle
from rust_capture_audit import audit
from verify_normalization import INPUT_NAMES


def line(x):
    return (json.dumps(x, separators=(",", ":")) + "\n").encode()


def sha(b):
    return hashlib.sha256(b).hexdigest()


class CaptureBundleTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        self.root = self.base / "capture"
        self.root.mkdir()
        self.output = self.base / "verified"
        self.raw = self.root / "binance.jsonl"
        self.norm = self.root / "binance.jsonl.normalized.jsonl"
        meta = dict(venue="binance", market="spot", symbol="BTCUSDT", requested_seconds=60)
        summary = dict(depth=1, trade=1, old=0, sessions=1, interruptions=0)
        data = [
            ("run_begin", 0, meta, {"type": "run_begin"}),
            ("session_begin", 1, "", {"type": "session_begin"}),
            ("snapshot", 1, {"lastUpdateId": 1, "bids": [], "asks": []}, {"type": "book_snapshot"}),
            ("event", 1, {"stream": "btcusdt@depth@100ms", "data": {"e":"depthUpdate","s":"BTCUSDT","U":2,"u":2}}, {"type": "book_delta"}),
            ("event", 1, {"stream": "btcusdt@aggTrade", "data": {"e":"aggTrade","s":"BTCUSDT","a":1}}, {"type": "trade_batch"}),
            ("session_end", 1, "time limit", {"type":"session_end","reason":"time limit"}),
            ("run_end", 0, summary, {"type":"run_end","raw_summary":summary}),
        ]
        raw, prefix = b"", b""
        for i, (kind, sid, body, payload) in enumerate(data):
            common = dict(session=sid, receipt_wall_ms=1000+i, receipt_mono_ns=i)
            raw += line(dict(version=2, seq=i, kind=kind, raw=body if isinstance(body,str) else json.dumps(body), **common))
            prefix += line(dict(version=1, raw_seq=i, source=meta, payload=payload, **common))
        inputs = {k: sha(k.encode()) for k in INPUT_NAMES}
        impl = sha(b"".join(k.encode()+b"\0"+inputs[k].encode()+b"\n" for k in INPUT_NAMES))
        provenance = dict(version=1, raw_sha256=sha(raw), raw_bytes=len(raw),
                          normalized_prefix_sha256=sha(prefix), normalized_prefix_bytes=len(prefix),
                          implementation=dict(normalizer_revision=2, implementation_sha256=impl, inputs_sha256=inputs))
        self.full_norm = prefix + line(dict(version=1, type="normalization_end", input_records=7, mapped_records=3,
                                           rejected_records=0, provenance=provenance))
        self.raw.write_bytes(raw)
        self.norm.write_bytes(self.full_norm)
        self.run = dict(version=1, modes=["binance"], requested_seconds=60,
                        archive_limit_bytes_per_source=512*1024**2,
                        clock=dict(origin="shared process monotonic", wall_before_ms=1000, wall_after_ms=1000))
        self.row = dict(mode="binance", archive="binance.jsonl", ok=True, archive_complete=True,
                        accepted_samples_present=True, bytes=len(raw), summary=summary,
                        telemetry=dict(local_archive_accounting_balanced=True, record_attempts=7, enqueued_records=7,
                                       written_records=7, synced_records=7, rejected_records=0, writer_errors=0,
                                       remaining_reserved_queue_bytes=0),
                        live_quality=dict(complete=True, normalized_records=7, mapped_records=3,
                                          normalization_rejections=0, provenance=provenance))
        self.write_report()

    def write_report(self):
        (self.root/"run.json").write_bytes(line(self.run))
        (self.root/"report.json").write_bytes(line(dict(
            version=1, requested_sources=1, sources_with_complete_pipeline=int(self.row["ok"]),
            sources_with_accepted_market_samples=1, all_sources_present=self.row["ok"], results=[self.row])))

    def test_verified_historical_and_create_only(self):
        r = run_bundle(self.root, self.output)
        self.assertTrue(r["all_observation_sources_verified"])
        self.assertEqual(r["sources"][0]["normalization_origin"], "live")
        with self.assertRaises(ValueError):
            run_bundle(self.root, self.output)

    def test_tampered_raw_never_rebuilt(self):
        data = self.raw.read_bytes().replace(b'"receipt_wall_ms":1001', b'"receipt_wall_ms":2001')
        self.raw.write_bytes(data)
        exe = self.base/"fake.exe"
        exe.touch()
        with patch("capture_bundle.rebuild") as rebuild:
            r = run_bundle(self.root, self.output, exe)
        rebuild.assert_not_called()
        self.assertIn("digest mismatch", r["sources"][0]["raw_error"])

    def test_incomplete_sidecar_rebuilt_without_changing_history(self):
        partial = self.full_norm.splitlines(keepends=True)[0]
        self.norm.write_bytes(partial)
        self.row["ok"] = False
        self.row["live_quality"] = dict(complete=False, provenance=None)
        self.write_report()
        exe = self.base/"fake.exe"
        exe.touch()
        def fake(exe, raw, target):
            target.write_bytes(self.full_norm)
            return 0
        with patch("capture_bundle.rebuild", side_effect=fake):
            r = run_bundle(self.root, self.output, exe)
        s = r["sources"][0]
        self.assertTrue(s["usable_for_observation_research"])
        self.assertFalse(s["live_pipeline_ok"])
        self.assertFalse(s["raw"]["raw_digest_pinned_by_live_report"])
        self.assertEqual(s["normalization_origin"], "offline_rebuild")
        self.assertEqual(self.norm.read_bytes(), partial)

    def test_missing_sidecar_is_not_success(self):
        self.norm.unlink()
        r = run_bundle(self.root, self.output)
        self.assertFalse(r["all_observation_sources_verified"])

    def test_incomplete_raw_and_path_injection(self):
        self.raw.write_bytes(b"".join(self.raw.read_bytes().splitlines(keepends=True)[:-1]))
        r = run_bundle(self.root, self.output)
        self.assertIsNone(r["sources"][0]["raw"])
        self.run["modes"] = ["../binance"]
        self.write_report()
        with self.assertRaises(ValueError):
            run_bundle(self.root, self.base/"other")

    def test_report_telemetry_disagreement(self):
        self.row["telemetry"]["synced_records"] = 6
        self.write_report()
        r = run_bundle(self.root, self.output)
        self.assertIn("accounting mismatch", r["sources"][0]["raw_error"])


if __name__ == "__main__":
    unittest.main()
