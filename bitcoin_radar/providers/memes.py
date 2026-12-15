"""New-pool research, explicit uncertainty and separate observed risk/activity."""
import math,re,time,sqlite3,json,threading
from contextlib import closing
from bitcoin_radar.providers.holders import snapshot as holder_snapshot,compare as compare_holders
from datetime import datetime,timezone
from concurrent.futures import ThreadPoolExecutor,as_completed
from urllib.parse import quote
GECKO='https://api.geckoterminal.com/api/v2/networks/'
DEX='https://api.dexscreener.com/'
GO='https://api.gopluslabs.io/api/v1/'
NETWORKS={'solana':'solana','base':'base','ethereum':'eth','bsc':'bsc'}
CHAIN_IDS={'base':'8453','ethereum':'1','bsc':'56'}

def number(value,minimum=0,maximum=1e18):
    if isinstance(value,bool):return None
    try:x=float(value)
    except (TypeError,ValueError,OverflowError):return None
    return x if math.isfinite(x) and minimum<=x<=maximum and (x==0 or abs(x)>=1e-30) else None

def address(chain,value):
    if not isinstance(value,str):return None
    if chain=='solana':return value if re.fullmatch(r'[1-9A-HJ-NP-Za-km-z]{32,44}',value) else None
    return value.lower() if re.fullmatch(r'0x[0-9a-fA-F]{40}',value) else None

def epoch(value):
    try:
        dt=datetime.fromisoformat(value.replace('Z','+00:00'))
        return dt.timestamp() if dt.tzinfo else None
    except (AttributeError,ValueError,OverflowError):return None

def pool_candidates(raw,chain,now):
    if not isinstance(raw.get('data'),list):raise ValueError('invalid pools')
    prefix=NETWORKS[chain]+'_';out=[]
    included={x.get('id'):x.get('attributes',{}) for x in raw.get('included',[]) if x.get('type')=='token'}
    for p in raw['data'][:20]:
        a=p.get('attributes',{})
        rel=p.get('relationships',{}).get('base_token',{}).get('data') or {}
        ident=rel.get('id','')
        token=address(chain,ident[len(prefix):]) if isinstance(ident,str) and ident.startswith(prefix) else None
        pool=address(chain,a.get('address'))
        created=epoch(a.get('pool_created_at'))
        if not token or not pool or created is None or not 0<=now-created<=7*86400:continue
        tx=(a.get('transactions') or {}).get('h1') or {}; vol=a.get('volume_usd') or {}
        meta=included.get(ident,{})
        out.append(dict(chain=chain,address=token,pool=pool,symbol=meta.get('symbol') or a.get('name','?').split(' / ')[0],
            name=meta.get('name'),created_epoch=created,age_hours=(now-created)/3600,
            liquidity=number(a.get('reserve_in_usd')),volume24h=number(vol.get('h24')),volume1h=number(vol.get('h1')),
            price_usd=number(a.get('base_token_price_usd')),fdv=number(a.get('fdv_usd')),market_cap=number(a.get('market_cap_usd')),
            buys1h=number(tx.get('buys')),sells1h=number(tx.get('sells')),buyers1h=number(tx.get('buyers')),sellers1h=number(tx.get('sellers')),
            discovery=['new_pool'],url='https://www.geckoterminal.com/'+NETWORKS[chain]+'/pools/'+pool))
    return out

def flag_value(v):
    if isinstance(v,dict):v=v.get('status')
    if type(v) not in (str,int,bool):return None
    if v in ('1',1,True):return True
    if v in ('0',0,False):return False
    return None

def security_assessment(chain,raw):
    if not isinstance(raw,dict) or not raw:return dict(status='unavailable',score=None,coverage=0,flags=[],unknown=['provider response missing'])
    rules=({'mintable':20,'freezable':25,'non_transferable':60,'closable':40,'balance_mutable_authority':40,'transfer_fee_upgradable':15}
           if chain=='solana' else {'is_honeypot':60,'cannot_sell_all':35,'is_mintable':20,'transfer_pausable':25,'is_blacklisted':20,'owner_change_balance':40,'slippage_modifiable':20,'is_proxy':10})
    flags=[];unknown=[];known=0
    for k,w in rules.items():
        v=flag_value(raw.get(k))
        if v is None:unknown.append(k)
        else:
            known+=1
            if v:flags.append(dict(code=k,points=w))
    if chain!='solana':
        for k in ('buy_tax','sell_tax'):
            v=number(raw.get(k),0,1)
            if v is None:unknown.append(k)
            else:
                known+=1
                if v>=.1:flags.append(dict(code=k,points=25,value=v))
        v=flag_value(raw.get('is_open_source'))
        if v is None:unknown.append('is_open_source')
        else:
            known+=1
            if not v:flags.append(dict(code='closed_source',points=25))
    holder_count=number(raw.get('holder_count'))
    creator_share=number(raw.get('creator_percent'),0,1)
    if creator_share is not None and creator_share>=.15:flags.append(dict(code='creator_concentration',points=20,value=creator_share))
    holders=raw.get('holders')
    shares=[number(h.get('percent'),0,1) for h in holders if isinstance(h,dict)] if isinstance(holders,list) else []
    top_share=sum(shares) if shares and all(s is not None for s in shares) and sum(shares)<=1.000001 else None
    # Raw top-holder sum includes pools/lockers; not evidence of common ownership.
    if top_share is not None and top_share>=.7:flags.append(dict(code='raw_top_holder_concentration',points=10,value=top_share))
    lp=raw.get('lp_holders');locked=[]
    if isinstance(lp,list):
        for h in lp:
            if isinstance(h,dict) and flag_value(h.get('is_locked')) is True:
                p=number(h.get('percent'),0,1)
                if p is not None:locked.append(p)
    reported_lock=sum(locked) if locked and sum(locked)<=1.000001 else None
    critical=any(f['code'] in ('is_honeypot','non_transferable','cannot_sell_all','balance_mutable_authority','owner_change_balance') for f in flags)
    return dict(status='critical_flags' if critical else 'partial' if unknown else 'checks_reported',
        score=min(100,sum(f['points'] for f in flags)) if known or flags else None,
        coverage=known/(len(rules)+(0 if chain=='solana' else 3)),flags=flags,unknown=unknown,
        holder_count=holder_count,creator_share=creator_share,reported_top_holder_share=top_share,
        reported_lp_locked_share=reported_lock,lp_lock_scope='provider reported top holders; pool identity and lock expiry not verified',
        holders=holder_snapshot(chain,raw,address),provider='GoPlus',caveat='Observed flags only; zero is not proof of safety. No sale simulation or independent audit.')

def fetch_security(get,chain,token):
    endpoint=GO+('solana/token_security' if chain=='solana' else 'token_security/'+CHAIN_IDS[chain])
    payload=get(endpoint,{'contract_addresses':token})
    if str(payload.get('code'))!='1' or not isinstance(payload.get('result'),dict):raise ValueError('security provider unavailable')
    result=payload['result']
    raw=next((v for k,v in result.items() if address(chain,k)==token),None)
    return security_assessment(chain,raw)

def activity(candidate):
    liq=candidate.get('liquidity');vol=candidate.get('volume1h');buys=candidate.get('buys1h');sells=candidate.get('sells1h')
    missing=[k for k in ('liquidity','volume1h','buys1h','sells1h') if candidate.get(k) is None]
    flags=[]
    if liq is None or liq<25000:flags.append('low_or_unknown_liquidity')
    if liq and candidate.get('fdv') is not None and candidate['fdv']/liq>30:flags.append('high_fdv_liquidity_ratio')
    if liq and vol is not None and vol/liq>5:flags.append('unusual_volume_liquidity_ratio')
    if candidate.get('age_hours',0)<1:flags.append('very_new_pool')
    if missing:return dict(score=None,missing=missing,flags=flags)
    # Research priority, not a probability, listing prediction or organic growth assertion.
    score=25*min(liq/100000,1)+25*min(vol/max(liq,1),1)+25*min((buys+sells)/200,1)
    score+=25*(min(buys,sells)/max(buys,sells,1))
    if 'unusual_volume_liquidity_ratio' in flags:score=min(score,50)
    return dict(score=round(score,1),missing=[],flags=flags)

class MemeRadar:
    def __init__(self,get,path,clock=time.time,security_limit=12):
        self.get=get;self.path=str(path);self.clock=clock;self.security_limit=security_limit;self.lock=threading.Lock()
        self.cached=None;self.cached_at=None
        self.stop_event=threading.Event();self.thread=None;self.status_lock=threading.Lock();self.error=None
        self.last_success=None
        with closing(self.db()) as db,db:
            db.execute('CREATE TABLE IF NOT EXISTS samples (chain TEXT, pool TEXT, token TEXT, observed INTEGER, payload TEXT, PRIMARY KEY(chain,pool,observed))')
            db.execute('CREATE INDEX IF NOT EXISTS samples_token_time ON samples(chain,token,observed DESC)')
            db.execute('CREATE INDEX IF NOT EXISTS samples_retention ON samples(observed)')
    def db(self):return sqlite3.connect(self.path,timeout=10)
    def start(self):
        if self.thread and self.thread.is_alive():return
        self.stop_event.clear()
        self.thread=threading.Thread(target=self.run,daemon=True,name='meme-radar');self.thread.start()
    def run(self):
        while not self.stop_event.is_set():
            try:
                self.scan()
            except Exception as e:
                with self.status_lock:self.error=type(e).__name__
            if self.stop_event.wait(300):break
    def stop(self):
        self.stop_event.set()
        if self.thread:self.thread.join(timeout=2)
    def report(self):
        with self.status_lock:
            result=self.last_success
            if result is None:return dict(as_of=None,candidates=[],failures=[],coverage='Waiting for first scan',status='unavailable' if self.error else 'warming_up',error=self.error)
            age=self.clock()-result[0]
            return dict(result[1],status='stale' if age>600 or self.error else 'partial' if result[1]['failures'] else 'ok',age_seconds=age,error=self.error)
    def history(self,chain,token):
        if chain not in NETWORKS or not address(chain,token):raise ValueError('invalid token identity')
        with closing(self.db()) as db,db:
            rows=db.execute('SELECT observed,payload FROM samples WHERE chain=? AND token=? ORDER BY observed DESC LIMIT 200',(chain,address(chain,token))).fetchall()
        return [dict(observed=t,pool=c['pool'],price_usd=c['price_usd'],liquidity=c['liquidity'],volume1h=c['volume1h'],security_status=c['security']['status']) for t,p in rows for c in [json.loads(p)]]
    def scan(self):
        with self.lock:
            now=self.clock()
            if self.cached is not None and now-self.cached_at<120:return dict(self.cached,cached=True)
            candidates=[];failures=[]
            with ThreadPoolExecutor(max_workers=4) as ex:
                jobs={ex.submit(self.get,GECKO+net+'/new_pools',{'include':'base_token','page':1}):chain for chain,net in NETWORKS.items()}
                for f in as_completed(jobs):
                    chain=jobs[f]
                    try:candidates.extend(pool_candidates(f.result(),chain,now))
                    except Exception as e:failures.append(chain+': '+type(e).__name__)
            if len(failures)==len(NETWORKS):
                with self.status_lock:self.error='all discovery sources failed'
                return self.report()
            # Group exact chain/address, keep the most liquid observed pool; preserve pool count.
            groups={}
            for c in candidates:groups.setdefault((c['chain'],c['address']),[]).append(c)
            candidates=[]
            for group in groups.values():
                c=max(group,key=lambda x:x['liquidity'] if x['liquidity'] is not None else -1)
                c['observed_pool_count']=len(group);c['activity']=activity(c)
                c['security']=dict(status='not_checked',score=None,coverage=0,flags=[],unknown=['scan budget'])
                c['classification']='unverified_token_not_confirmed_memecoin'
                candidates.append(c)
            candidates.sort(key=lambda x:(-(x['activity']['score'] if x['activity']['score'] is not None else -1),x['chain'],x['address']))
            # Round-robin allocation across chains avoids one network taking the whole budget.
            queues={chain:[c for c in candidates if c['chain']==chain] for chain in NETWORKS};selected=[]
            while len(selected)<self.security_limit and any(queues.values()):
                for chain,q in queues.items():
                    if q and len(selected)<self.security_limit:selected.append(q.pop(0))
            with ThreadPoolExecutor(max_workers=3) as ex:
                jobs={ex.submit(fetch_security,self.get,c['chain'],c['address']):c for c in selected}
                for f in as_completed(jobs):
                    c=jobs[f]
                    try:c['security']=f.result()
                    except Exception as e:c['security']=dict(status='unavailable',score=None,coverage=0,flags=[],unknown=[type(e).__name__])
            with closing(self.db()) as db,db:
                for c in candidates:
                    previous=db.execute('SELECT observed,payload FROM samples WHERE chain=? AND pool=? ORDER BY observed DESC LIMIT 1',(c['chain'],c['pool'])).fetchone()
                    c['history']=None;c['holder_changes']=None
                    if previous:
                        old=json.loads(previous[1]);old_liq=old.get('liquidity');new_liq=c['liquidity'];old_price=old.get('price_usd');new_price=c['price_usd']
                        c['holder_changes']=compare_holders(old.get('security',{}).get('holders'),c['security'].get('holders',{}))
                        c['history']=dict(elapsed_seconds=max(0,now-previous[0]),
                            liquidity_change_pct=(new_liq/old_liq-1)*100 if old_liq and new_liq is not None else None,
                            price_change_pct=(new_price/old_price-1)*100 if old_price and new_price is not None else None)
                    db.execute('INSERT OR REPLACE INTO samples VALUES (?,?,?,?,?)',(c['chain'],c['pool'],c['address'],int(now),json.dumps(c,allow_nan=False)))
                db.execute('DELETE FROM samples WHERE observed<?',(now-30*86400,))
            self.cached=dict(as_of=datetime.fromtimestamp(now,timezone.utc).isoformat(),candidates=candidates,failures=failures,
                coverage='First new-pool page per chain, up to 20 pools each; not pre-launch discovery. Token classification and CEX listing prospects unverified.',cached=False)
            self.cached_at=self.clock()
            with self.status_lock:self.last_success=(now,self.cached);self.error=None
            return self.cached
