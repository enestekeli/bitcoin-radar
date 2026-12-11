import tempfile,unittest,sqlite3
from pathlib import Path
from contextlib import closing
from micro_archive import RotatingArchive,ArchiveRecorder,encode_payload,decode_payload,archive_usage,FORMAT_V1
from micro_library import catalog,event_page
from micro_replay import replay

class RotationTests(unittest.TestCase):
    def test_compression_and_old_text(self):
        raw='{"data":"'+('x'*2000)+'"}'
        z=encode_payload(raw)
        self.assertIsInstance(z,bytes)
        self.assertEqual(decode_payload(z),decode_payload(raw))
        with self.assertRaises(ValueError):decode_payload(z+b"x")
    def test_rotate_only_at_boundary(self):
        with tempfile.TemporaryDirectory() as d:
            a=RotatingArchive(d,soft_bytes=1,max_bytes=1024**2,total_bytes=8*1024**2,reserve_bytes=0)
            a.start()
            try:
                self.assertTrue(a.submit("session_begin",{}))
                self.assertTrue(a.submit("session_end",{}))
                first=a.current.path
                self.assertTrue(a.submit("session_begin",{}))
                self.assertNotEqual(a.current.path,first)
                self.assertTrue(a.submit("session_end",{}))
            finally:a.close()
            self.assertTrue(replay(first)["clean_end"])
            self.assertTrue(replay(a.current.path)["clean_end"])
            self.assertEqual(a.report()["rotations"],1)
    def test_budget_preserves_files(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/"capture-20261212-000000-abcdefabcdef.sqlite3"
            p.write_bytes(b"x"*100)
            a=RotatingArchive(d,soft_bytes=1,max_bytes=100,total_bytes=200,reserve_bytes=0)
            a.start()
            self.assertEqual(a.report()["error"],"archive_budget")
            self.assertEqual(archive_usage(d),100)
            self.assertEqual(p.read_bytes(),b"x"*100)
    def test_catalog_and_page(self):
        with tempfile.TemporaryDirectory() as d:
            a=ArchiveRecorder(d,reserve_bytes=0)
            a.start()
            try:
                a.submit("session_begin",{})
                for i in range(201):
                    a.submit("event",dict(e="aggTrade",s="BTCUSDT",a=i,T=1000,p="100",q="2",m=False))
                a.submit("session_end",{})
                self.assertEqual(catalog(d)["files"],[])
            finally:a.close()
            name=a.path.name
            self.assertEqual(catalog(d)["files"][0]["records"],203)
            first=event_page(d,name);self.assertFalse(first["done"]);self.assertEqual(len(first["rows"]),200)
            rest=event_page(d,name,first["next_cursor"]);self.assertTrue(rest["done"]);self.assertEqual(len(rest["rows"]),3)
            self.assertEqual(first["rows"][1]["price"],100)
            with self.assertRaises(ValueError):event_page(d,"../"+name)
            with self.assertRaises(ValueError):event_page(d,name,999)
    def test_v1_reader(self):
        with tempfile.TemporaryDirectory() as d:
            a=ArchiveRecorder(d,reserve_bytes=0);a.start()
            a.submit("session_begin",{});a.submit("session_end",{});a.close()
            with closing(sqlite3.connect(a.path)) as db,db:
                db.execute("UPDATE meta SET value=? WHERE key='format'",(FORMAT_V1,))
            self.assertTrue(replay(a.path)["clean_end"])
