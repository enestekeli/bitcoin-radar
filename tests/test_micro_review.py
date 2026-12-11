import shutil,tempfile,unittest
from pathlib import Path
from micro_archive import ArchiveRecorder
from micro_review import review,pool_group
from micro_markout import NS

def capture(root,wall):
    a=ArchiveRecorder(root,reserve_bytes=0);a.start()
    a.submit("session_begin",{},wall,a.origin)
    a.submit("session_end",{},wall+1000,a.origin+NS)
    a.close()
    return a.path

class ReviewTests(unittest.TestCase):
    def test_duplicate_and_nonoverlap(self):
        with tempfile.TemporaryDirectory() as d:
            a=capture(d,10000);b=capture(d,12000)
            copy=Path(d)/"copy.sqlite3";shutil.copyfile(a,copy)
            r=review([a,b,copy])
            self.assertEqual(len(r["sources"]),2)
            self.assertEqual(r["excluded"][0]["reason"],"duplicate_content")
            self.assertEqual(r["pooled"]["status"],"descriptive_only")
            self.assertEqual(len(r["pooled"]["groups"]),54)
            self.assertIsNone(r["pooled"]["comparisons"][0]["mean_net_difference_bps"])
    def test_overlap_disables_pool(self):
        with tempfile.TemporaryDirectory() as d:
            a=capture(d,10000);b=capture(d,10500)
            r=review([a,b])
            self.assertEqual(r["pooled"]["status"],"not_pooled")
            self.assertEqual(len(r["individual"]),2)
            self.assertIn("overlaps",r["pooled"]["warnings"][0])
    def test_invalid_excluded(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/"bad.sqlite3";p.write_bytes(b"broken")
            r=review([p])
            self.assertEqual(r["pooled"]["status"],"not_pooled")
            self.assertEqual(len(r["excluded"]),1)
    def test_weighted_means_and_missing(self):
        a=dict(kind="a",scenario="r",horizon_seconds=1,candidates=2,entries=2,resolved=1,missing={"missing_gap":1},
               means={"net_bps":2.},positive_net_fraction=1.)
        b=dict(a,candidates=3,entries=3,resolved=3,missing={},means={"net_bps":-2.},positive_net_fraction=0.)
        g=pool_group([a,b])
        self.assertEqual(g["means"]["net_bps"],-1)
        self.assertEqual(g["resolution_fraction"],.8)
        self.assertEqual(g["positive_net_fraction"],.25)
        self.assertEqual(g["missing"],{"missing_gap":1})
