import unittest
from decimal import Decimal as D
from walls import WallTracker
from scenarios import scenario_geometry
class WallTests(unittest.TestCase):
    def setUp(self):
        self.now=100;self.w=WallTracker(clock=lambda:self.now,band_bps=100,bucket='10')
        self.b={D(9999):D(1),D(9951):D(100)};self.a={D(10001):D(1),D(10051):D(1)}
    def test_wall(self):
        x=self.w.update(self.b,self.a,True)
        self.assertEqual(x['walls'][0]['side'],'bid');self.assertEqual(x['walls'][0]['lower'],9950)
    def test_disappearance(self):
        self.w.update(self.b,self.a,True);self.now+=1
        self.b[D(9951)]=D(1)
        self.assertEqual(len(self.w.update(self.b,self.a,True)['disappearances']),1)
    def test_gap(self):
        self.w.update(self.b,self.a,True);self.now+=3
        self.b[D(9951)]=D(1)
        self.assertFalse(self.w.update(self.b,self.a,True)['disappearances'])
    def test_balanced_buckets_not_walls(self):
        bids={D(9999):D(20),D(9951):D(20)}
        self.assertFalse(self.w.update(bids,self.a,True)['walls'])
    def test_uncovered(self):
        self.assertFalse(self.w.update(self.b,self.a,False)['available'])
    def test_duration(self):
        self.w.update(self.b,self.a,True);self.now+=1
        self.assertEqual(self.w.update(self.b,self.a,True)['walls'][0]['observed_seconds'],1)

class ScenarioTests(unittest.TestCase):
    def test_both(self):
        f=dict(price=100,atr=2,support=[98],resistance=[104])
        a,b=scenario_geometry(f,10)
        self.assertEqual(a['invalidation'],97.5);self.assertAlmostEqual(a['net_reward_risk'],3.9/2.6)
        self.assertEqual(b['reference_target'],98)
    def test_missing(self):
        self.assertEqual(scenario_geometry(dict(price=100,atr=2,support=[],resistance=[104])),[])
    def test_cost(self):
        a=scenario_geometry(dict(price=100,atr=2,support=[98],resistance=[100.01]),10)[0]
        self.assertFalse(a['net_reward_positive']);self.assertEqual(a['net_reward_risk'],0)
