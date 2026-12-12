import unittest
from micro_uncertainty import interval

def sample(offset=0,value=2.):
    return [dict(block=i,net_bps=value) for i in range(offset,offset+60)]

class UncertaintyTests(unittest.TestCase):
    def test_minimum_and_null(self):
        r=interval([sample()])
        self.assertEqual(r["status"],"insufficient")
        self.assertIsNone(r["interval_bps"])
        self.assertEqual(r["estimate_bps"],2)
    def test_constant_and_repeatable(self):
        data=[sample(),sample(),sample()]
        a=interval(data);b=interval(data)
        self.assertEqual(a,b)
        self.assertEqual(a["clusters"],30)
        self.assertEqual(a["interval_bps"],[2.,2.])
    def test_mixed_and_missing_grid(self):
        data=[sample(value=-1),sample(value=1),sample(value=3)]
        r=interval(data)
        self.assertAlmostEqual(r["estimate_bps"],1)
        self.assertLess(r["interval_bps"][0],1)
        self.assertGreater(r["interval_bps"][1],1)
        sparse=interval([[dict(block=0,net_bps=1),dict(block=100,net_bps=2)]])
        self.assertEqual(sparse["clusters"],2)
        self.assertEqual(sparse["matched_blocks"],2)
    def test_duplicate_nonfinite_rejected(self):
        for rows in ([dict(block=1,net_bps=1),dict(block=1,net_bps=2)],
                     [dict(block=1,net_bps=float("nan"))]):
            with self.assertRaises(ValueError):interval([rows])
