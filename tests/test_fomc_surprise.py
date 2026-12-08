import unittest,tempfile
from datetime import datetime,timezone
from pathlib import Path
from fomc import schedule
from macro_surprise import parse,report
def ts(s):return datetime.fromisoformat(s.replace('Z','+00:00')).timestamp()
class FomcTests(unittest.TestCase):
    def test_december(self):
        x=schedule(ts('2026-12-08T15:00:00Z'));self.assertTrue(x['available'])
        self.assertEqual(x['events'][0]['time'],'2026-12-09T19:00:00+00:00')
        self.assertFalse(x['events'][0]['tentative'])
    def test_dst(self):
        x=schedule(ts('2027-03-16T15:00:00Z'))
        self.assertEqual(x['events'][0]['time'],'2027-03-17T18:00:00+00:00')
        self.assertTrue(x['events'][0]['tentative'])
    def test_strategy_no_rate(self):
        x=schedule(ts('2027-10-26T15:00:00Z'))
        self.assertFalse(any(e['time'].startswith('2027-10-27') for e in x['events']))
    def test_expiry(self):self.assertFalse(schedule(ts('2028-01-01T12:00:00Z'))['available'])
class SurpriseTests(unittest.TestCase):
    def row(self):
        return dict(indicator='CPI_MOM',unit='percent',release_at='2026-12-01T13:30:00Z',expected_at='2026-11-30T12:00:00Z',actual_at='2026-12-01T13:30:00Z',expected=.2,actual=.3,expectation_source='https://example.com/consensus',actual_source='https://example.com/release')
    def test_difference(self):self.assertAlmostEqual(parse([self.row()],ts('2026-12-08T00:00:00Z'))[0]['difference'],.1)
    def test_future_expectation(self):
        r=self.row();r['expected_at']=r['actual_at']
        with self.assertRaises(ValueError):parse([r],ts('2026-12-08T00:00:00Z'))
    def test_units(self):
        r=self.row();r['unit']='thousand_jobs'
        with self.assertRaises(ValueError):parse([r],ts('2026-12-08T00:00:00Z'))
    def test_unconfigured(self):
        with tempfile.TemporaryDirectory() as d:self.assertEqual(report(Path(d)/'missing.json',0)['status'],'not_configured')
