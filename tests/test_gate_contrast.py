import json,unittest
from gate_contrast import compare,DAY
def row(day,reason,outcome,interval="5m",strategy="trend",version="v1",limits=None,offset=0):
    t=day*DAY+offset
    p=dict(strategy=strategy,analysis_fresh=True,version=version,limits=limits or {"risk":.005},decision=reason)
    return (interval,t,t+1000,json.dumps(p),outcome,t+2000 if outcome is not None else None)
class GateContrastTests(unittest.TestCase):
    def test_balanced_day_means(self):
        rows=[]
        for d in range(20):
            rows.extend([row(d,"market_gates_passed",2),row(d,"blocked",1),row(d,"market_gates_passed",2),row(d,"blocked",1)])
        r=compare(rows,22*DAY)["comparisons"][0]
        self.assertEqual(r["matched_blocks"],20);self.assertEqual(r["status"],"descriptive")
        self.assertAlmostEqual(r["mean_difference_pct"],1)
    def test_no_cross_interval_version_strategy_or_day(self):
        rows=[row(0,"market_gates_passed",1),row(0,"blocked",0,interval="1h"),
              row(0,"blocked",0,strategy="breakout"),row(0,"blocked",0,version="v2"),row(1,"blocked",0)]
        self.assertTrue(all(g["matched_blocks"]==0 for g in compare(rows,3*DAY)["comparisons"]))
    def test_unresolved_retained(self):
        rows=[]
        for d in range(20):
            rows.extend([row(d,"market_gates_passed",2),row(d,"blocked",1),row(d,"market_gates_passed",None),row(d,"blocked",1)])
        r=compare(rows,22*DAY)["comparisons"][0]
        self.assertEqual(r["pass_mature"],40);self.assertEqual(r["pass_resolved"],20)
        self.assertEqual(r["status"],"insufficient");self.assertIsNone(r["mean_difference_pct"])
    def test_immature_and_unversioned_excluded(self):
        rows=[row(0,"blocked",None,version=None),row(2,"blocked",None)]
        r=compare(rows,2*DAY)
        self.assertEqual(r["excluded_mature"],1);self.assertEqual(r["comparisons"],[])
