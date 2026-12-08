import unittest
from decimal import Decimal as D
from volume_profile import profile
from market_risk import enrich_risk
class VolumeRiskTests(unittest.TestCase):
    def test_empty(self):self.assertIsNone(profile([]))
    def test_profile(self):
        x=profile([(1,D(101),D(80),False),(2,D(121),D(20),True)])
        self.assertEqual(x['poc'],105);self.assertEqual(x['val'],100);self.assertEqual(x['vah'],110)
        self.assertAlmostEqual(x['value_share'],.8)
    def test_contiguous(self):
        x=profile([(1,D(101),D(55),False),(2,D(121),D(45),True)])
        self.assertEqual(x['val'],100);self.assertEqual(x['vah'],130)
    def test_tie(self):
        x=profile([(1,D(101),D(50),False),(2,D(111),D(50),True)])
        self.assertEqual(x['poc'],105)
    def test_risk_incomplete_preserved(self):
        x=enrich_risk(dict(score=10,level='incomplete',reasons=[]),dict(direction='bullish'),None,dict(last_funding_rate=.002,basis_bps=50))
        self.assertEqual(x['score'],30);self.assertEqual(x['level'],'incomplete')
    def test_flow_conflict(self):
        flow=dict(windows={'60':dict(complete=True,count=50,taker_buy_share=.2)})
        x=enrich_risk(dict(score=20,level='low',reasons=[]),dict(direction='bullish'),flow,None)
        self.assertEqual(x['score'],35);self.assertEqual(x['level'],'medium')
    def test_warmup_not_used(self):
        flow=dict(windows={'60':dict(complete=False,count=50,taker_buy_share=.2)})
        x=enrich_risk(dict(score=20,level='low',reasons=[]),dict(direction='bullish'),flow,None)
        self.assertEqual(x['score'],20)
