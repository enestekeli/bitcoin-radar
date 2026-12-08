import unittest
from structure import market_structure,regime
def rows(values):
    return [dict(t=i*60,o=c,h=h,l=l,c=c) for i,(h,l,c) in enumerate(values)]
class StructureTests(unittest.TestCase):
    def test_confirmation(self):
        r=rows([(10,8,9),(12,9,10),(11,8,9)])
        self.assertEqual(market_structure(r[:2],1)['pivots'],[])
        p=market_structure(r,1)['pivots'][0]
        self.assertEqual(p['t'],60);self.assertEqual(p['confirmed_t'],120)
    def test_bos(self):
        r=rows([(10,8,9),(12,9,10),(11,8,9),(14,10,13)])
        e=market_structure(r,1)['events']
        self.assertEqual(e[-1]['kind'],'BOS');self.assertEqual(e[-1]['side'],'bullish')
    def test_sweep(self):
        r=rows([(10,8,9),(12,9,10),(11,8,9),(14,10,11)])
        e=market_structure(r,1)['events']
        self.assertEqual(e[-1]['kind'],'SWEEP');self.assertEqual(e[-1]['side'],'bearish')
    def test_fvg_fill(self):
        r=rows([(10,8,9),(13,10,12),(15,12,14),(14,9,11)])
        g=market_structure(r,1)['gaps'][0]
        self.assertEqual(g['lower'],10);self.assertEqual(g['filled_t'],180)
    def test_prefix_events(self):
        r=rows([(10,8,9),(12,9,10),(11,8,9),(14,10,13),(15,11,14)])
        full=market_structure(r,1)
        for n in range(1,len(r)+1):
            x=market_structure(r[:n],1)
            self.assertEqual(x['events'],[e for e in full['events'] if e['t']<=r[n-1]['t']])
    def test_regime(self):
        r=rows([(100+i+1,100+i-1,100+i) for i in range(50)])
        self.assertEqual(regime(r,2,2)['name'],'trending')
        flat=rows([(101,99,100)]*50)
        self.assertEqual(regime(flat,2,0)['name'],'ranging')
    def test_tied_pivots(self):
        r=rows([(10,8,9),(12,9,10),(12,8,10),(10,8,9)])
        self.assertFalse(any(x['side']=='high' for x in market_structure(r,1)['pivots']))
