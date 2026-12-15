"""Daily-date matched return correlations and global crypto market context."""
import csv,io,time,threading
from datetime import datetime,timezone,date,timedelta
from statistics import correlation
from math import isfinite,log
from concurrent.futures import ThreadPoolExecutor,as_completed
from pathlib import Path
from bitcoin_radar.orchestration.engine import parse_klines
FRED='https://fred.stlouisfed.org/graph/fredgraph.csv'
GLOBAL='https://api.coingecko.com/api/v3/global'
SERIES={'NASDAQCOM':'Nasdaq Composite','DTWEXBGS':'Fed broad dollar index (not DXY)'}
def parse_series(raw,key,today):
    reader=csv.DictReader(io.StringIO(raw.decode('utf-8-sig')))
    if reader.fieldnames not in (['observation_date',key],['DATE',key],['date',key]):raise ValueError('unexpected series header')
    out={};seen=set()
    for r in reader:
        day=date.fromisoformat(r[reader.fieldnames[0]])
        if day in seen:raise ValueError('duplicate date')
        seen.add(day)
        if day>=today or r[key] in ('','.'):continue
        p=float(r[key])
        if not isfinite(p) or not 0<p<1e18:raise ValueError('invalid level')
        out[day]=p
    if not out:raise ValueError('no observations')
    return out
def matched(btc,other,today,days):
    common=sorted(d for d in btc.keys()&other.keys() if today-timedelta(days=days+1)<=d<today)
    x=[];y=[];ends=[]
    for a,b in zip(common,common[1:]):
        if (b-a).days>4 or b<today-timedelta(days=days):continue
        x.append(log(btc[b]/btc[a]));y.append(log(other[b]/other[a]));ends.append(b)
    minimum=15 if days==30 else 40
    value=None
    if len(x)>=minimum:
        try:value=max(-1,min(1,correlation(x,y)))
        except ValueError:pass
    return dict(days=days,count=len(x),correlation=value,last_date=ends[-1].isoformat() if ends else None,
                status='observed' if value is not None else 'insufficient')
def global_snapshot(raw,now):
    r=raw['data'];ts=r['updated_at']
    if type(ts) is not int or not 0<=now-ts<=900:raise ValueError('stale global snapshot')
    values=[r['market_cap_percentage']['btc'],r['total_market_cap']['usd'],r['total_volume']['usd'],r['market_cap_change_percentage_24h_usd']]
    if not all(type(x) in (int,float) and isfinite(x) for x in values) or not 0<=values[0]<=100 or not 0<values[1]<1e18 or not 0<=values[2]<1e18:raise ValueError('invalid market totals')
    return dict(status='observed',as_of=ts,btc_dominance_pct=values[0],total_market_cap_usd=values[1],total_volume_usd=values[2],cap_change_24h_pct=values[3],source='CoinGecko global',url='https://www.coingecko.com/en/global-charts')
class MacroContext:
    def __init__(self,get,root,clock=time.time):
        self.get=get;self.root=Path(root);self.clock=clock;self.lock=threading.Lock();self.cached=None;self.checked=None
    def peek(self):
        # Publication replaces the whole dict; do not block market analysis on HTTP.
        if self.cached is None:return {'status':'not_loaded'}
        return self._report()
    def _report(self):
        now=self.clock();r=dict(self.cached)
        if now-r['checked']>1800:r['status']='stale'
        g=r.get('global')
        if g and g.get('status')=='observed' and now-g['as_of']>900:r['global']=dict(g,status='stale')
        return r
    def report(self):
        with self.lock:
            now=self.clock()
            if self.cached and now-self.checked<300:return self._report()
            today=datetime.fromtimestamp(now,timezone.utc).date();start=today-timedelta(days=120)
            def btc():
                rows=parse_klines(self.get('https://data-api.binance.vision/api/v3/klines',{'symbol':'BTCUSDT','interval':'1d','limit':122}),now=int(now*1000))
                return {datetime.fromtimestamp(r['t']/1000,timezone.utc).date():r['c'] for r in rows if r['end']-r['t']==86399999}
            def fred(key):return parse_series(self.get(FRED,{'id':key,'cosd':start.isoformat(),'coed':today.isoformat()},raw=True),key,today)
            def local(key):
                with (self.root/('macro_'+key.lower()+'.csv')).open('rb') as f:
                    raw=f.read(200001)
                if len(raw)>200000:raise ValueError('local series too large')
                return parse_series(raw,key,today)
            jobs={'BTC':btc,'global':lambda:global_snapshot(self.get(GLOBAL),now)}
            for key in SERIES:jobs[key]=lambda key=key:fred(key)
            for key in ('DXY','GOLD'):jobs[key]=lambda key=key:local(key)
            out={};errors={}
            with ThreadPoolExecutor(max_workers=4) as pool:
                tasks={pool.submit(fn):key for key,fn in jobs.items()}
                for f in as_completed(tasks):
                    key=tasks[f]
                    try:out[key]=f.result()
                    except Exception as e:errors[key]=type(e).__name__
            rows=[]
            for key,label in dict(SERIES,DXY='DXY (local)',GOLD='Gold (local)').items():
                obs=out.get(key,{});last=max(obs) if obs else None
                status='not_configured' if errors.get(key)=='FileNotFoundError' else 'unavailable' if not obs or not out.get('BTC') else 'stale' if (today-last).days>10 else 'observed'
                rows.append(dict(key=key,label=label,status=status,last_date=last.isoformat() if last else None,
                                 windows=[matched(out['BTC'],obs,today,d) for d in (30,90)] if status=='observed' else [],
                                 source='FRED' if key in SERIES else 'operator supplied, unverified',
                                 url='https://fred.stlouisfed.org/series/'+key if key in SERIES else None))
            result=dict(status='partial' if errors else 'ok',checked=now,correlations=rows,errors=errors,
                scope='Pearson correlation of log returns between common observation dates, 30/90 calendar days. Weekend intervals matched, gaps >4 days excluded. BTC USDT UTC closes and traditional market fixing times differ; no synchronized intraday data or causal inference. Fed broad dollar index is not DXY. Local DXY/gold not independently verified.')
            # Public key name kept explicit in all responses.
            result['global']=out.get('global')
            self.cached=result
            self.checked=now
            return self._report()
