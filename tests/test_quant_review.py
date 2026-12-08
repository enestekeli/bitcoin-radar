import hashlib
import io
import json
import unittest
from zipfile import ZipFile
from quant_lab import protocol
from quant_review import review

def fixture(mutate=None):
    p, phash = protocol()
    rid = "fixture"
    results, events = [], []
    for interval in p["intervals"]:
        for strategy in p["strategies"]:
            for f in p["filter_multiples"]:
                t = dict(run_id=rid, protocol_hash=phash, interval=interval, strategy=strategy, filter_multiple=f)
                m = dict(return_pct=1+f, buy_hold_return_pct=50, max_drawdown_pct=3,
                         cost_rejections=f, trade_count=100, mean_r=.1, profit_factor=1.2, sharpe=.4)
                results.append(dict(t, metrics=m, calendar_year_return_pct={"2024": 1}))
                events.extend([dict(t,event="started"),dict(t,event="completed",metrics=dict(m))])
    r = dict(protocol=p,protocol_sha256=phash,run_id=rid,status="development_only",
             holdout_read=False,results=results,attempted_trials=16,historical_bars=100)
    if mutate:
        mutate(r, events)
    buf = io.BytesIO()
    with ZipFile(buf,"w") as z:
        z.writestr("development-fixture.json",json.dumps(r))
        z.writestr("trials.jsonl","\n".join(json.dumps(x) for x in events))
    raw=buf.getvalue()
    return raw,hashlib.sha256(raw).hexdigest()

class QuantReviewTests(unittest.TestCase):
    def test_paired_benchmark(self):
        r=review(*fixture())
        self.assertEqual(r["completed_trials"],16)
        self.assertEqual(len(r["paired_results"]),8)
        self.assertEqual(r["paired_results"][0]["static_allocation_buy_hold_pct"],5)
        self.assertEqual(r["paired_results"][0]["filter_delta_pp"],4)
        self.assertEqual(r["paired_results"][0]["excess_vs_static_allocation_pp"],0)
    def test_hash_mismatch(self):
        with self.assertRaisesRegex(ValueError,"checksum"):
            review(fixture()[0],"0"*64)
    def test_holdout_rejected(self):
        with self.assertRaisesRegex(ValueError,"development-only"):
            review(*fixture(lambda r,e:r.update(holdout_read=True)))
    def test_missing_trial_rejected(self):
        with self.assertRaisesRegex(ValueError,"missing or duplicate"):
            review(*fixture(lambda r,e:r["results"].pop()))
    def test_ledger_metrics_mismatch(self):
        with self.assertRaisesRegex(ValueError,"ledger metric"):
            review(*fixture(lambda r,e:e[1]["metrics"].update(return_pct=900)))
    def test_completed_before_started(self):
        with self.assertRaisesRegex(ValueError,"ledger metric"):
            review(*fixture(lambda r,e:e.reverse()))
