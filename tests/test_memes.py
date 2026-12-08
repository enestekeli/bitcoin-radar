import unittest,tempfile
from pathlib import Path
from memes import *
A='0x'+'a'*40
P='0x'+'b'*40
NOW=1760000000
def pools():
    return dict(data=[dict(attributes=dict(address=P,name='TEST / WETH',pool_created_at=datetime.fromtimestamp(NOW-600,timezone.utc).isoformat(),reserve_in_usd='50000',volume_usd={'h1':'20000'},transactions={'h1':{'buys':20,'sells':10}}),relationships={'base_token':{'data':{'id':'eth_'+A}}})])
class MemeTests(unittest.TestCase):
    def test_addresses(self):
        self.assertEqual(address('ethereum','0x'+'A'*40),A)
        self.assertIsNone(address('solana','0x'+ 'a'*40))
    def test_parse(self):
        c=pool_candidates(pools(),'ethereum',NOW)[0];self.assertEqual(c['address'],A);self.assertEqual(c['liquidity'],50000);self.assertIsNone(c['market_cap'])
    def test_wrong_network(self):self.assertFalse(pool_candidates(pools(),'base',NOW))
    def test_missing(self):self.assertIsNone(activity({})['score'])
    def test_unknown_security(self):
        r=security_assessment('ethereum',{'holder_count':'100'})
        self.assertIsNone(r['score']);self.assertEqual(r['status'],'partial');self.assertEqual(r['coverage'],0)
    def test_honeypot(self):
        r=security_assessment('ethereum',{'is_honeypot':'1','sell_tax':'.2'})
        self.assertEqual(r['status'],'critical_flags');self.assertEqual(r['score'],85)
    def test_solana(self):
        r=security_assessment('solana',{'mintable':{'status':'1'},'freezable':{'status':'0'}})
        self.assertEqual(r['score'],20);self.assertEqual(r['status'],'partial')
    def test_lp_unknown(self):
        self.assertIsNone(security_assessment('ethereum',{'lp_holders':[{'is_locked':'0','percent':'.5'}]})['reported_lp_locked_share'])
    def test_history_cache(self):
        now=[NOW]; calls=[]
        def get(url,params):
            calls.append(url)
            if 'goplus' in url:return {'code':1,'result':{A:{'is_honeypot':'1'}}}
            return pools() if '/eth/' in url else {'data':[]}
        with tempfile.TemporaryDirectory() as d:
            m=MemeRadar(get,Path(d)/'m.db',clock=lambda:now[0])
            first=m.scan();self.assertEqual(len(first['candidates']),1)
            self.assertEqual(first['candidates'][0]['security']['status'],'critical_flags')
            count=len(calls);self.assertTrue(m.scan()['cached']);self.assertEqual(len(calls),count)
            now[0]+=121;self.assertEqual(m.scan()['candidates'][0]['history']['liquidity_change_pct'],0)
    def test_status_and_history(self):
        now=[NOW]
        def get(url,params):
            if 'goplus' in url:return {'code':1,'result':{A:{'is_honeypot':'0'}}}
            return pools() if '/eth/' in url else {'data':[]}
        with tempfile.TemporaryDirectory() as d:
            m=MemeRadar(get,Path(d)/'m.db',clock=lambda:now[0])
            self.assertEqual(m.report()['status'],'warming_up')
            m.scan();self.assertEqual(m.report()['status'],'ok')
            self.assertEqual(len(m.history('ethereum',A)),1)
            now[0]+=601;self.assertEqual(m.report()['status'],'stale')
            with self.assertRaises(ValueError):m.history('bad',A)
    def test_provider_missing(self):
        with self.assertRaises(ValueError):fetch_security(lambda *a:{'code':0},'ethereum',A)

    def test_all_discovery_failed_preserves_last(self):
        now=[NOW];broken=[False]
        def get(url,p):
            if broken[0]:raise OSError()
            return pools() if '/eth/' in url else {'data':[]}
        with tempfile.TemporaryDirectory() as d:
            r=MemeRadar(get,Path(d)/'m.db',clock=lambda:now[0],security_limit=0)
            r.scan();last=r.report()['as_of'];broken[0]=True;now[0]+=301
            x=r.scan();self.assertEqual(x['status'],'stale');self.assertEqual(x['as_of'],last)
    def test_initial_failure(self):
        def bad(*a):raise OSError()
        with tempfile.TemporaryDirectory() as d:
            r=MemeRadar(bad,Path(d)/'m.db',clock=lambda:NOW)
            self.assertEqual(r.scan()['status'],'unavailable')
    def test_extreme_number(self):
        self.assertIsNone(number('1e300'));self.assertIsNone(number('1e-300'))
    def test_float_flag_rejected(self):self.assertIsNone(flag_value(1.0))
