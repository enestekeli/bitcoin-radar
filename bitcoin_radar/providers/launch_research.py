"""Separate profile-driven DEX discovery. Promotion is not organic demand."""
from concurrent.futures import ThreadPoolExecutor,as_completed
from datetime import datetime,timezone
from urllib.parse import quote
import time,threading
from bitcoin_radar.providers.memes import address,number,activity,NETWORKS,fetch_security
BASE='https://api.dexscreener.com/'

def profile_ids(raw,limit=12):
    if not isinstance(raw,list):raise ValueError('invalid profiles response')
    ids=[]
    for r in raw[:100]:
        if not isinstance(r,dict):continue
        chain=r.get('chainId')
        if chain not in NETWORKS:continue
        token=address(chain,r.get('tokenAddress'))
        if token and (chain,token) not in ids:ids.append((chain,token))
        if len(ids)>=limit:break
    return ids

def pair_candidate(raw,chain,token,now,max_age_days=7):
    if not isinstance(raw,list):raise ValueError('invalid token pair response')
    candidates=[]
    for p in raw[:100]:
        if not isinstance(p,dict) or p.get('chainId')!=chain or address(chain,(p.get('baseToken') or {}).get('address'))!=token:continue
        pool=address(chain,p.get('pairAddress'))
        ts=number(p.get('pairCreatedAt'))
        if not pool or ts is None or not 0<=now-ts/1000 or (max_age_days is not None and now-ts/1000>max_age_days*86400):continue
        liq=number((p.get('liquidity') or {}).get('usd'))
        vol=p.get('volume') or {};tx=(p.get('txns') or {}).get('h1') or {};base=p['baseToken']
        c=dict(chain=chain,address=token,pool=pool,symbol=str(base.get('symbol') or '?')[:80],
               name=str(base.get('name') or '')[:160],age_hours=(now-ts/1000)/3600,created_epoch=ts/1000,
               liquidity=liq,volume1h=number(vol.get('h1')),volume24h=number(vol.get('h24')),
               buys1h=number(tx.get('buys')),sells1h=number(tx.get('sells')),price_usd=number(p.get('priceUsd')),
               fdv=number(p.get('fdv')),market_cap=number(p.get('marketCap')),boosts_active=number((p.get('boosts') or {}).get('active')),
               url='https://dexscreener.com/'+chain+'/'+pool,classification='unverified_token_not_confirmed_memecoin',
               discovery=['recent_profile','observed_new_pool'])
        c['activity']=activity(c)
        candidates.append(c)
    return max(candidates,key=lambda c:c['liquidity'] if c['liquidity'] is not None else -1) if candidates else None

class LaunchResearch:
    def __init__(self,get,clock=time.time):
        self.get=get;self.clock=clock;self.lock=threading.Lock();self.last=None;self.checked=None;self.failure=None
    def report(self):
        with self.lock:
            now=self.clock()
            if self.checked is None or now-self.checked>=300:
                self.checked=now
                try:
                    ids=profile_ids(self.get(BASE+'token-profiles/latest/v1'))
                    rows=[];errors=[]
                    with ThreadPoolExecutor(max_workers=3) as ex:
                        work={ex.submit(self.get,BASE+'token-pairs/v1/'+c+'/'+quote(t,safe='')):(c,t) for c,t in ids}
                        for f in as_completed(work):
                            c,t=work[f]
                            try:
                                p=pair_candidate(f.result(),c,t,now)
                                if p:rows.append(p)
                            except Exception as e:errors.append(dict(chain=c,address=t,error=type(e).__name__))
                    if ids and len(errors)==len(ids):raise ValueError('all pair lookups failed')
                    rows.sort(key=lambda r:(-(r['activity']['score'] if r['activity']['score'] is not None else -1),r['chain'],r['address']))
                    for r in rows:r['security']=dict(status='not_checked',score=None,coverage=0,flags=[],unknown=['bounded lookup budget'])
                    with ThreadPoolExecutor(max_workers=2) as ex:
                        work={ex.submit(fetch_security,self.get,r['chain'],r['address']):r for r in rows[:4]}
                        for f in as_completed(work):
                            try:work[f]['security']=f.result()
                            except Exception as e:work[f]['security']=dict(status='unavailable',score=None,coverage=0,flags=[],unknown=[type(e).__name__])
                    self.last=dict(status='partial' if errors else 'ok',as_of=datetime.fromtimestamp(now,timezone.utc).isoformat(),
                                   candidates=rows,errors=errors,profiles_checked=len(ids),
                                   scope='Up to 12 recent DEX Screener profiles; newest observed base-token pools <=7 days, highest observed liquidity per token, up to four security checks. Profile or boost is promotion, not organic demand. Not pre-launch or CEX listing prediction.')
                    self.failure=None
                except Exception as e:self.failure=type(e).__name__
            if self.last is None:return dict(status='unavailable',candidates=[],error=self.failure)
            return dict(self.last,status='stale' if self.failure else self.last['status'],error=self.failure)
