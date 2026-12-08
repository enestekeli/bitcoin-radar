import unittest,copy
from fusion import synthesize
NOW=1800000000000
def market():
    return dict(selected=dict(interval='15m',last_close_ms=NOW-1,direction='bullish',price=100,rsi=55,atr_pct=.5,structure={'state':'bullish'},regime={'name':'trending'}),
        frames=[dict(interval='1h',last_close_ms=NOW-1,direction='bullish')],missing=[],
        depth=dict(type='WebSocket synchronized spot book',received_ms=NOW-100,age_seconds=.1,band_covered=True,imbalance=.4,spread_bps=1),live_status='live',
        flow=dict(age_seconds=.1,windows={'60':dict(complete=True,count=40,taker_buy_share=.7,delta_quote=100)}),
        derivatives=dict(as_of_ms=NOW,last_funding_rate=.0001,basis_bps=1,open_interest_btc=10),
        news_context=dict(as_of=NOW/1000,missing=[]),news=[],calendar=dict(available=True,checked=NOW/1000,imminent=[]),
        risk=dict(score=10,level='low',reasons=[]),scenarios=[],selection=[dict(interval='15m',score=2,higher_agreement=1,context_count=1)])
class FusionTests(unittest.TestCase):
    def test_complete(self):
        r=synthesize(market(),NOW);self.assertEqual(r['assessment'],'reviewable');self.assertEqual(len(r['evidence']),8)
    def test_conflict(self):
        m=market();m['depth']['imbalance']=-.5
        r=synthesize(m,NOW);self.assertEqual(r['assessment'],'caution');self.assertEqual(r['conflicts'][0]['b'],'L1')
    def test_stale(self):
        m=market();m['depth']['received_ms']-=5000
        r=synthesize(m,NOW);self.assertEqual(r['assessment'],'insufficient_data');self.assertIn('fresh covered live book',r['missing'])
    def test_flow_warmup(self):
        m=market();m['flow']['windows']['60']['complete']=False
        self.assertIn('complete 60s trade flow',synthesize(m,NOW)['missing'])
    def test_news_no_direction(self):
        m=market();m['news']=[dict(title='Bitcoin price rises',priority='high',age_hours=1)]
        r=synthesize(m,NOW);self.assertEqual(r['assessment'],'caution');self.assertEqual(r['evidence'][-2]['direction'],'neutral')
    def test_calendar(self):
        m=market();m['calendar']['imminent']=[dict(epoch=NOW/1000+60,title='CPI')]
        self.assertIn('Yakın ekonomik veri açıklaması',synthesize(m,NOW)['blockers'])
    def test_incomplete_risk(self):
        m=market();m['risk']['level']='incomplete'
        self.assertEqual(synthesize(m,NOW)['assessment'],'insufficient_data')
    def test_no_mutation(self):
        m=market();before=copy.deepcopy(m);synthesize(m,NOW);self.assertEqual(m,before)
