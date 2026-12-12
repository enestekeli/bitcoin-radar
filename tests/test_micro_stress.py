import unittest
from scripts.micro_stress import run

class MicroStressTests(unittest.TestCase):
    def test_small_capture_and_replay(self):
        r=run(200,0,True)
        self.assertEqual(r["status"],"ok")
        self.assertEqual(r["accepted_market_events"],200)
        self.assertEqual(r["recorder"]["committed"],203)
        self.assertEqual(r["expected_depth_updates"],20)
        self.assertEqual(r["expected_trades"],180)
        self.assertEqual(r["replay"]["accepted_trades"],180)
        self.assertGreater(r["bytes_per_market_event"],0)
        self.assertGreater(r["recorder"]["peak_pending_bytes"],0)
    def test_bounds(self):
        for events,rate in ((99,0),(1000001,0),(100,-1),(100,50001)):
            with self.assertRaises(ValueError):run(events,rate)
