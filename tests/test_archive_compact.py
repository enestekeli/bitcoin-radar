import json
from pathlib import Path
import sys
import tempfile
import unittest
import zipfile

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from archive_compact import compact_closed, compact_backlog, restore, NAMES, ARCHIVE, MANIFEST


class CompactionTests(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name)
    def segment(self,n):
        p=self.root/f"segment-{n:06d}"
        p.mkdir()
        for k in ("report.json","run.json"):
            (p/k).write_text("{}",encoding="utf-8")
        for k in NAMES:
            (p/k).write_bytes((k+" test data\n").encode()*1000)
        return p
    def test_roundtrip_and_active_exclusion(self):
        first=self.segment(0)
        latest=self.segment(1)
        original={n:(first/n).read_bytes() for n in NAMES}
        r=compact_backlog(self.root)
        self.assertEqual(len(r["compacted"]),1)
        self.assertTrue(all(not (first/n).exists() for n in NAMES))
        self.assertTrue(all((latest/n).exists() for n in NAMES))
        self.assertTrue((first/"report.json").exists())
        self.assertLess(r["compacted"][0]["archive_bytes"],sum(map(len,original.values())))
        out=self.root/"restored"
        restore(first,out)
        self.assertEqual({n:(out/n).read_bytes() for n in NAMES},original)
        self.assertEqual((out/"run.json").read_bytes(),b"{}")
    def test_interrupted_reclaim_restarts(self):
        p=self.segment(0)
        original=(p/NAMES[0]).read_bytes()
        compact_closed(p)
        (p/NAMES[0]).write_bytes(original)
        self.assertEqual(compact_closed(p)["reclaimed_bytes"],len(original))
        self.assertFalse((p/NAMES[0]).exists())
    def test_corrupt_archive_preserves_original(self):
        p=self.segment(0)
        original=(p/NAMES[0]).read_bytes()
        compact_closed(p)
        (p/NAMES[0]).write_bytes(original)
        with (p/ARCHIVE).open("ab") as f:
            f.write(b"corrupt")
        with self.assertRaises(ValueError):
            compact_closed(p)
        self.assertEqual((p/NAMES[0]).read_bytes(),original)
    def test_changed_original_refused(self):
        p=self.segment(0)
        compact_closed(p)
        (p/NAMES[0]).write_bytes(b"changed")
        with self.assertRaises(ValueError):
            compact_closed(p)
        self.assertEqual((p/NAMES[0]).read_bytes(),b"changed")
    def test_existing_archive_without_manifest(self):
        p=self.segment(0)
        with zipfile.ZipFile(p/ARCHIVE,"w",compression=zipfile.ZIP_DEFLATED) as z:
            for n in NAMES:
                z.write(p/n,n)
        compact_closed(p)
        self.assertTrue((p/MANIFEST).exists())
    def test_missing_report_not_touched(self):
        p=self.segment(0)
        (p/"report.json").unlink()
        self.segment(1)
        self.assertEqual(compact_backlog(self.root)["compacted"],[])
        self.assertTrue((p/NAMES[0]).exists())


if __name__=="__main__":
    unittest.main()
