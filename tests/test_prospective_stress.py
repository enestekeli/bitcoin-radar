import unittest
from scripts.prospective_stress import run

class ProspectiveStressTests(unittest.TestCase):
    def test_full_window_recovery(self):
        r=run()
        self.assertEqual(r["slots"],540)
        self.assertEqual(r["simulated_days"],90)
        self.assertGreater(r["restarts"],0)
        self.assertGreater(r["simulated_provider_failures"],0)
        self.assertGreater(r["unique_candidates"],100)
        self.assertEqual(r["unique_candidates"],r["resolved"]+r["missing_reference"])
        self.assertEqual(r["review_status"],"descriptive_review_ready")
