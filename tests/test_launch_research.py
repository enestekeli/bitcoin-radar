import unittest
from launch_research import profile_ids,pair_candidate,LaunchResearch
NOW=1800000000
A='0x'+'a'*40;P='0x'+'b'*40;B='0x'+'c'*40
def profile():return dict(chainId='ethereum',tokenAddress=A)
def pair(**kw):
    r=dict(chainId='ethereum',baseToken=dict(address=A,symbol='TEST'),pairAddress=P,pairCreatedAt=(NOW-600)*1000,liquidity={'usd':50000},volume={'h1':20000},txns={'h1':{'buys':10,'sells':10}},boosts={'active':2})
    r.update(kw);return r
class LaunchTests(unittest.TestCase):
    def test_profile_dedup(self):
        self.assertEqual(profile_ids([profile(),profile(),dict(chainId='bad',tokenAddress=A)]),[('ethereum',A)])
    def test_exact_base(self):
        self.assertIsNone(pair_candidate([pair(baseToken={'address':B})],'ethereum',A,NOW))
    def test_old_pool(self):
        self.assertIsNone(pair_candidate([pair(pairCreatedAt=(NOW-8*86400)*1000)],'ethereum',A,NOW))
    def test_highest_liquidity(self):
        x=pair_candidate([pair(),pair(pairAddress=B,liquidity={'usd':100000})],'ethereum',A,NOW)
        self.assertEqual(x['pool'],B);self.assertEqual(x['boosts_active'],2)
    def test_cache_failure(self):
        now=[NOW];broken=[False]
        def get(url,p=None):
            if broken[0]:raise OSError()
            if 'profiles' in url:return [profile()]
            if 'goplus' in url:return {'code':1,'result':{A:{'is_honeypot':'1'}}}
            return [pair()]
        r=LaunchResearch(get,lambda:now[0]);a=r.report()
        self.assertEqual(a['candidates'][0]['security']['status'],'critical_flags')
        broken[0]=True;now[0]+=301
        self.assertEqual(r.report()['status'],'stale');self.assertEqual(r.report()['as_of'],a['as_of'])
    def test_all_pairs_failed(self):
        def get(url):
            if 'profiles' in url:return [profile()]
            raise OSError()
        self.assertEqual(LaunchResearch(get,lambda:NOW).report()['status'],'unavailable')
