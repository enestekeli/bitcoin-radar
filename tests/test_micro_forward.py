import hashlib,tempfile,unittest
from pathlib import Path
from unittest.mock import patch
from micro_archive import ArchiveRecorder
from micro_forward import windows,utc_ms,bounded_paths,plan,evaluate,load_plan,write_new,canonical,primary_rows
from micro_markout import DIRECTIONS,NS

def capture(root,wall):
    a=ArchiveRecorder(root,reserve_bytes=0);a.start()
    a.submit("session_begin",{},wall,a.origin)
    a.submit("session_end",{},wall+1000,a.origin+NS);a.close()
    return a.path

def report(winner=None,sha="test",wall=None):
    wall=(70000 if sha=="test" else 1000) if wall is None else wall
    groups=[];comparisons=[]
    for k in DIRECTIONS:
        good=k==winner
        a=dict(resolved=110,resolution_fraction=1.,means=dict(net_bps=2. if good else -1.))
        groups.append(dict(kind=k,scenario="moderate",horizon_seconds=5,candidate=a,control=a))
        comparisons.append(dict(kind=k,scenario="moderate",horizon_seconds=5,matched_blocks=25,
                                mean_net_difference_bps=3. if good else -2.))
    return dict(excluded=[],sources=[dict(sha256=sha,quality=dict(first_wall_ms=wall,last_wall_ms=wall+1000,wall_backsteps=0))],pooled=dict(status="descriptive_only",groups=groups,comparisons=comparisons))

class ForwardTests(unittest.TestCase):
    def test_windows_and_utc(self):
        self.assertEqual(utc_ms("1970-01-01T00:00:01Z"),1000)
        self.assertEqual(windows(0,1000,100000)["test_start_ms"],61000)
        for s in ("2026-12-12T01:00:00","2026-12-12T01:00:00+03:00"):
            with self.assertRaises(ValueError):utc_ms(s)
        with self.assertRaises(ValueError):windows(0,1000,61000)
    def test_whole_file_and_embargo(self):
        with tempfile.TemporaryDirectory() as d:
            p=capture(d,1000)
            self.assertEqual(bounded_paths([p],0,2001),[p.resolve()])
            for start,end in ((0,2000),(1001,3000),(61000,90000)):
                with self.assertRaises(ValueError):bounded_paths([p],start,end)
    def test_selection_is_frozen(self):
        with tempfile.TemporaryDirectory() as d:
            train=capture(d,1000);test=capture(d,70000)
            with patch("micro_forward.review",return_value=report("sell_absorption","train")) as run:
                p=plan([train],0,5000,100000)
                self.assertEqual(run.call_count,1);self.assertEqual(run.call_args.args[0],[train.resolve()])
            with patch("micro_forward.review",return_value=report("buy_absorption","test")):
                out=evaluate(p,[test])
            self.assertEqual(out["selected"],"sell_absorption")
            self.assertFalse(out["test"]["eligible"])
            self.assertNotIn("development",out)
    def test_no_candidate_no_test_access(self):
        with tempfile.TemporaryDirectory() as d:
            pth=capture(d,1000)
            with patch("micro_forward.review",return_value=report(wall=1000)):
                p=plan([pth],0,5000,100000)
            with patch("micro_forward.review",side_effect=AssertionError("future accessed")):
                self.assertEqual(evaluate(p,[])["status"],"no_development_candidate")
    def test_hash_guard_and_no_overwrite(self):
        with tempfile.TemporaryDirectory() as d:
            f=Path(d)/"plan.json"
            p=dict(version="micro-forward-fold-v1",windows=windows(0,5000,100000),selected=None,development=[],training_sources=[])
            write_new(f,p);sha=hashlib.sha256(canonical(p)).hexdigest()
            self.assertEqual(load_plan(f,sha),p)
            with self.assertRaises(FileExistsError):write_new(f,p)
            f.write_bytes(f.read_bytes()+b" ")
            with self.assertRaisesRegex(ValueError,"fingerprint"):load_plan(f,sha)
    def test_quality_fail_closed(self):
        r=report("sell_absorption");r["excluded"]=[dict(reason="bad")]
        with self.assertRaises(ValueError):primary_rows(r)

    def test_post_review_bounds_checked(self):
        with tempfile.TemporaryDirectory() as d:
            train=capture(d,1000)
            with patch("micro_forward.review",return_value=report("sell_absorption","train",wall=70000)):
                with self.assertRaisesRegex(ValueError,"outside window"):plan([train],0,5000,100000)
