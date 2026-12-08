import unittest
from oi_history import parse_history,STEP
NOW=1800000000000
def rows():
    return [dict(symbol='BTCUSDT',timestamp=NOW-(48-i)*STEP,sumOpenInterest=str(100+i),sumOpenInterestValue='100000') for i in range(49)]
class OITests(unittest.TestCase):
    def test_changes(self):
        x=parse_history(rows(),NOW);self.assertAlmostEqual(x['changes_pct']['4h'],48);self.assertAlmostEqual(x['changes_pct']['5m'],(148/147-1)*100)
    def test_gap(self):
        x=rows();del x[5]
        with self.assertRaises(ValueError):parse_history(x,NOW)
    def test_stale(self):
        with self.assertRaises(ValueError):parse_history(rows(),NOW+STEP*4)
    def test_short_history(self):
        self.assertIsNone(parse_history(rows()[-2:],NOW)['changes_pct']['1h'])
