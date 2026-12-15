import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from verify_normalization import verify,INPUT_NAMES

def sha(b):
    return hashlib.sha256(b).hexdigest()

def line(v):
    return (json.dumps(v,separators=(",",":"))+"\n").encode()

class LineageTests(unittest.TestCase):
    def setUp(self):
        t=tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        self.raw=Path(t.name)/"raw"
        self.norm=Path(t.name)/"norm"
        meta={"venue":"binance","market":"spot","symbol":"BTCUSDT","requested_seconds":60}
        records=[("run_begin",0,json.dumps(meta),{"type":"run_begin"}),
                 ("session_begin",1,"",{"type":"session_begin"}),
                 ("event",1,"{}",{"type":"control"}),
                 ("session_end",1,"time limit",{"type":"session_end","reason":"time limit"}),
                 ("run_end",0,"{}",{"type":"run_end","raw_summary":{}})]
        r=b"";n=b""
        for i,(kind,sid,raw,payload) in enumerate(records):
            common=dict(session=sid,receipt_wall_ms=1000+i,receipt_mono_ns=i)
            r+=line(dict(version=2,seq=i,kind=kind,raw=raw,**common))
            n+=line(dict(version=1,raw_seq=i,source=meta,payload=payload,**common))
        inputs={k:sha(k.encode()) for k in INPUT_NAMES}
        self.implementation=sha(b"".join(k.encode()+b"\0"+inputs[k].encode()+b"\n" for k in INPUT_NAMES))
        terminal=dict(version=1,type="normalization_end",input_records=5,mapped_records=1,rejected_records=0,
                      provenance=dict(version=1,raw_sha256=sha(r),raw_bytes=len(r),normalized_prefix_sha256=sha(n),
                        normalized_prefix_bytes=len(n),implementation=dict(normalizer_revision=2,implementation_sha256=self.implementation,inputs_sha256=inputs)))
        self.raw.write_bytes(r);self.norm.write_bytes(n+line(terminal))

    def test_valid_and_expected(self):
        r=verify(self.raw,self.norm,self.implementation)
        self.assertTrue(r["verified_lineage"])
        self.assertEqual(r["normalized_sha256"],sha(self.norm.read_bytes()))

    def test_raw_change(self):
        self.raw.write_bytes(self.raw.read_bytes().replace(b'"raw":"{}"',b'"raw":"[]"',1))
        with self.assertRaises(ValueError):
            verify(self.raw,self.norm)

    def test_payload_change(self):
        self.norm.write_bytes(self.norm.read_bytes().replace(b'"type":"control"',b'"type":"changed"'))
        with self.assertRaises(ValueError):
            verify(self.raw,self.norm)

    def test_extra_and_wrong_fingerprint(self):
        with self.assertRaises(ValueError):
            verify(self.raw,self.norm,"0"*64)
        self.norm.write_bytes(self.norm.read_bytes()+b"{}\n")
        with self.assertRaises(ValueError):
            verify(self.raw,self.norm)

    def test_missing_terminal(self):
        self.norm.write_bytes(b"".join(self.norm.read_bytes().splitlines(keepends=True)[:-1]))
        with self.assertRaises(ValueError):
            verify(self.raw,self.norm)

if __name__=="__main__":
    unittest.main()
