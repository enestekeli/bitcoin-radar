import unittest
from scripts.research_soak import sample,summary,ROUTES

def fixture(i=0):
    return dict(runtime=dict(uptime_seconds=100+i*30,cpu_seconds=i,rss_bytes=100,threads=5),
        live=dict(status="live",error=None,book={"mid":100},flow={"windows":{"60":{"complete":True}}}),
        archive=dict(state="recording",error=None,accepted=100+i*10,committed=100+i*10,previous_committed=0,archive_bytes=1000+i*100,archive_budget_bytes=100000),
        shadow=dict(state="observing",error=None,checkpoint=dict(state="saving",file="same",saved_ms=(1000+i*30)*1000)),
        research=dict(mode="research_shadow",auto_paper_enabled=False,manual_virtual_fills_allowed=False,
          observation=dict(protocol="prospective-shadow-v2",status="collecting",coverage=dict(polls=10+i,valid_polls=10+i),selected_candles=i,unique_candidates=0,resolved=0)))

def rows():
    return [sample(lambda path:fixture(i)[next(k for k,v in ROUTES.items() if v==path)],wall=lambda:1000+i*30,mono=lambda:i*30) for i in range(5)]

class ResearchSoakTests(unittest.TestCase):
    def test_nullable_error_is_not_http_failure(self):
        r=rows()[0];self.assertTrue(r["requests"]["live"]["ok"]);self.assertTrue(r["archive_ok"]);self.assertTrue(r["checkpoint_ok"])
    def test_healthy_no_signal_is_valid(self):
        r=summary(rows(),150,30,True)
        self.assertEqual(r["status"],"sampled_checks_passed");self.assertEqual(r["candidates_delta"],0);self.assertEqual(r["committed_delta"],40)
    def test_no_progress_not_green(self):
        x=rows()
        for r in x:r.update(polls=10,valid_polls=10,candles=0)
        self.assertIn("v2_no_progress",summary(x,150,30,True)["problems"])
    def test_failure_and_restart_and_partial(self):
        x=rows();x[-1].update(archive_state="failed",archive_ok=False,uptime=1)
        r=summary(x,86400,30,False)
        self.assertTrue({"archive_health","process_restart","insufficient_sample_coverage"}.issubset(r["problems"]))
    def test_rotation_preserves_total(self):
        x=rows();x[-1].update(previous_committed=130,committed=10,accepted=10)
        r=summary(x,150,30,True)
        self.assertEqual(r["committed_delta"],40);self.assertNotIn("archive_counter_regression",r["problems"])
