import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from market_walk_forward import choose, folds, summarize, wall_bounds, run, MARKETS, SIGNALS, HORIZONS


def capture(i, winner="imbalance", score=1, active=20):
    return dict(wall_first_ms=i*1000,wall_last_ms=i*1000+999,metrics={
        s:{str(h):dict(active=active,mean_signed_mid_bps=score if s==winner and h==1 else -1,
                       matched_long_mid_bps=0) for h in HORIZONS} for s in SIGNALS})


def inventory(n=9):
    return {i:{mode:capture(i) for mode in MARKETS} for i in range(n)}


class WalkForwardTests(unittest.TestCase):
    def test_train_only_embargo_and_future(self):
        a=inventory()
        a[6]["binance"]=capture(6,"ofi_1s",1000)
        a[7]["binance"]=capture(7,"ofi_1s",1000)
        first=folds(a,"binance")[0]
        self.assertEqual(first["training_segments"],list(range(6)))
        self.assertEqual(first["embargo_segments"],[6])
        self.assertEqual(first["selection"]["signal"],"imbalance")
        self.assertEqual(first["test_metrics"]["mean_signed_mid_bps"],-1)
        a[8]["binance"]=capture(8,"tfi_1s",9999)
        self.assertEqual(folds(a,"binance")[0],first)

    def test_no_eligible_and_blocked_test(self):
        a=inventory(8)
        a[7]["binance"]=None
        r=folds(a,"binance")
        self.assertEqual(r[0]["state"],"blocked")
        for i in range(3):
            a[i]["binance"]=None
        self.assertEqual(folds(a,"binance")[0]["state"],"abstain")
        self.assertIsNone(choose([capture(i,score=-1) for i in range(6)])[0])
        self.assertEqual(summarize(r)["evaluated"],0)

    def test_overlap_fails(self):
        a=inventory(8)
        a[7]["binance"]["wall_first_ms"]=100
        with self.assertRaises(ValueError):
            folds(a,"binance")

    def test_wall_digest_and_backstep(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/"raw"
            def write(end):
                data=b"".join((json.dumps(r)+"\n").encode() for r in [
                    dict(kind="run_begin",receipt_wall_ms=100),
                    dict(kind="run_end",receipt_wall_ms=end)])
                p.write_bytes(data)
                return hashlib.sha256(data).hexdigest()
            digest=write(200)
            self.assertEqual(wall_bounds(p,digest),(100,200))
            with self.assertRaises(ValueError):
                wall_bounds(p,"bad")
            with self.assertRaises(ValueError):
                wall_bounds(p,write(90))

    def test_missing_inventory_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)
            root=p/"batch"
            root.mkdir()
            rotation=p/"rotation"
            rotation.mkdir()
            entries=[dict(segment=f"segment-{i:06d}",mode=mode,state="blocked")
                     for i in (0,2) for mode in MARKETS]
            m=dict(version=1,rotation=str(rotation),entries=entries)
            (root/"manifest.json").write_text(json.dumps(m),encoding="utf-8")
            with self.assertRaises(ValueError):
                run([root],p/"out.json")
            self.assertFalse((p/"out.json").exists())


if __name__=="__main__":
    unittest.main()
