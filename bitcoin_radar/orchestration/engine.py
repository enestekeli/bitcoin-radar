"""Deterministic read-only market research. No order placement."""
from statistics import mean, median
from math import isfinite
from bitcoin_radar.analysis.structure import market_structure, regime
import time

INTERVALS={'1m':60,'3m':180,'5m':300,'15m':900,'30m':1800,'1h':3600,'4h':14400,'1d':86400,'1w':604800}
MODES={'scalp':['1m','3m','5m','15m','1h','4h'], 'day':['5m','15m','30m','1h','4h','1d'], 'swing':['15m','1h','4h','1d','1w'], 'auto':['1m','3m','5m','15m','30m','1h','4h','1d']}

def ema(xs,n):
    if len(xs)<n:return [None]*len(xs)
    out=[None]*(n-1)+[mean(xs[:n])]; k=2/(n+1)
    for x in xs[n:]:out.append(x*k+out[-1]*(1-k))
    return out

def wilder(xs,n):
    if len(xs)<n:return [None]*len(xs)
    out=[None]*(n-1)+[mean(xs[:n])]
    for x in xs[n:]:out.append((out[-1]*(n-1)+x)/n)
    return out

def rsi(xs,n=14):
    d=[b-a for a,b in zip(xs,xs[1:])]; g=wilder([max(x,0) for x in d],n); l=wilder([max(-x,0) for x in d],n)
    return [None]+[None if a is None else 50 if a==b==0 else 100 if b==0 else 100-100/(1+a/b) for a,b in zip(g,l)]

def parse_klines(raw,now=None):
    now=int(time.time()*1000) if now is None else now
    rows=[]
    for x in raw:
        if int(x[6])>=now:continue
        o,h,l,c,v,q,b=map(float,[x[1],x[2],x[3],x[4],x[5],x[7],x[10]])
        if not all(isfinite(z) for z in [o,h,l,c,v,q,b]) or not (0<l<=min(o,c)<=max(o,c)<=h and v>=0 and 0<=b<=q):raise ValueError('invalid candle')
        rows.append(dict(t=int(x[0]),end=int(x[6]),o=o,h=h,l=l,c=c,v=v,q=q,b=b))
    if any(a['t']>=b['t'] for a,b in zip(rows,rows[1:])):raise ValueError('unordered/duplicate candles')
    return rows

def analyze(rows,interval,now=None):
    if len(rows)<200:raise ValueError('200 closed candles required')
    ms=INTERVALS[interval]*1000
    if any(b['t']-a['t']!=ms for a,b in zip(rows,rows[1:])):raise ValueError('candle gap')
    now=int(time.time()*1000) if now is None else now
    if any(x['end']!=x['t']+ms-1 for x in rows):raise ValueError('invalid candle duration')
    if not 0<now-rows[-1]['end']<=ms*1.5:raise ValueError('stale or open candle feed')
    c=[x['c'] for x in rows]; price=c[-1]; e={n:ema(c,n) for n in (9,21,50,100,200)}
    tr=[rows[0]['h']-rows[0]['l']]+[max(x['h']-x['l'],abs(x['h']-p['c']),abs(x['l']-p['c'])) for p,x in zip(rows,rows[1:])]
    atr_series=wilder(tr,14);atr=atr_series[-1]; strength=abs(e[21][-1]-e[50][-1])/max(atr,1e-12)
    direction='bullish' if e[21][-1]>e[50][-1] and price>e[21][-1] else 'bearish' if e[21][-1]<e[50][-1] and price<e[21][-1] else 'mixed'
    fast=ema(c,12); slow=ema(c,26); mac=[a-b for a,b in zip(fast,slow) if a is not None and b is not None]; sig=ema(mac,9)[-1]
    base=median([x['v'] for x in rows[-21:-1]]); vr=rows[-1]['v']/base if base else None
    pivots=[]
    for i in range(max(2,len(rows)-100),len(rows)-2):
        w=rows[i-2:i+3]
        if rows[i]['h']==max(x['h'] for x in w):pivots.append(rows[i]['h'])
        if rows[i]['l']==min(x['l'] for x in w):pivots.append(rows[i]['l'])
    support=sorted(set(x for x in pivots if x<price),reverse=True)[:3]; resistance=sorted(set(x for x in pivots if x>price))[:3]
    quote=sum(x['q'] for x in rows[-10:]); taker=sum(x['b'] for x in rows[-10:])/quote if quote else None
    window=rows[-20:]; avg=mean(c[-20:]); sd=mean((x-avg)**2 for x in c[-20:])**.5
    volume=sum(x['v'] for x in window)
    vwap=sum(x['q'] for x in window)/volume if volume else None
    cvd=sum(2*x['b']-x['q'] for x in rows[-10:])
    from bitcoin_radar.strategy.policies import STRATEGIES,policy
    rs=rsi(c)
    signals={k:policy(rows,len(rows)-1,e[21],e[50],atr_series,rs,k) for k in STRATEGIES}
    return dict(strategy_signals=signals,structure=market_structure(rows[-120:]),regime=regime(rows,atr,strength),interval=interval,price=price,direction=direction,rsi=rs[-1],atr=atr,atr_pct=100*atr/price,trend_strength=strength,relative_volume=vr,taker_buy_share=taker,macd_histogram=mac[-1]-sig,support=support,resistance=resistance,ema={str(k):v[-120:] for k,v in e.items()},candles=rows[-120:],bollinger=dict(lower=avg-2*sd,middle=avg,upper=avg+2*sd),rolling_vwap_20=vwap,quote_delta_10=cvd,last_close_ms=rows[-1]['end'])

PREFERRED={'scalp':('1m','3m','5m','15m'),'day':('5m','15m','30m','1h'),'swing':('1h','4h','1d'),'auto':('1m','3m','5m','15m','30m','1h')}

def frame_rank(frames,mode):
    preferred=PREFERRED[mode]
    pool=[f for f in frames if f['interval'] in preferred]
    ranks=[]
    for f in pool:
        higher=[x for x in frames if INTERVALS[x['interval']]>INTERVALS[f['interval']] and x.get('direction') not in (None,'mixed')]
        agreement=sum(x['direction']==f.get('direction') for x in higher)/len(higher) if higher else 0
        score=min(f['trend_strength'],3)+.35*min(f['relative_volume'] or 0,3)-.7*max(0,f['atr_pct']-1.5)+agreement
        ranks.append(dict(interval=f['interval'],score=round(score,6),higher_agreement=agreement,context_count=len(higher)))
    return sorted(ranks,key=lambda x:(-x['score'],INTERVALS[x['interval']]))

def choose_frame(frames,mode):
    ranks=frame_rank(frames,mode)
    if not ranks:raise ValueError('no suitable timeframe')
    return next(f for f in frames if f['interval']==ranks[0]['interval'])

def depth_metrics(raw):
    bids=sorted([tuple(map(float,x)) for x in raw['bids']],reverse=True); asks=sorted([tuple(map(float,x)) for x in raw['asks']])
    if not bids or not asks or any(not isfinite(p) or not isfinite(q) or p<=0 or q<=0 for p,q in bids+asks):raise ValueError('invalid order book')
    if len({p for p,q in bids})!=len(bids) or len({p for p,q in asks})!=len(asks):raise ValueError('duplicate book level')
    best_bid=bids[0][0]; best_ask=asks[0][0]
    if best_bid>=best_ask:raise ValueError('crossed order book')
    mid=(best_bid+best_ask)/2
    b=sum(p*q for p,q in bids if p>=mid*.998); a=sum(p*q for p,q in asks if p<=mid*1.002)
    coverage=bids[-1][0]<=mid*.998 and asks[-1][0]>=mid*1.002
    return dict(mid=mid,spread_bps=(best_ask-best_bid)/mid*10000,imbalance=(b-a)/(b+a) if b+a and coverage else None,bid_notional=b,ask_notional=a,band_bps=20,band_covered=coverage,last_update_id=raw.get('lastUpdateId'),bids=bids[:20],asks=asks[:20],type='REST snapshot; not a synchronized live book')

def risk_report(frame,frames,depth,news,missing):
    score=0; reasons=[]; missing=list(missing)
    def add(n,s):
        nonlocal score
        score+=n; reasons.append({'points':n,'reason':s})
    context=[x for x in frames if INTERVALS[x['interval']]>INTERVALS[frame['interval']] and x['direction']!='mixed']
    if frame['direction']=='mixed':add(20,'Net trend yok')
    if any(x['direction']!=frame['direction'] for x in context):add(25,'Üst zaman dilimi trendiyle uyuşmazlık')
    if not context:add(15,'Üst zaman dilimi teyidi yok')
    if frame['atr_pct']>1:add(20,'ATR volatilitesi yüksek')
    if frame['rsi']>75 or frame['rsi']<25:add(15,'RSI uç bölgede')
    if frame['relative_volume'] is None or frame['relative_volume']<.7:add(10,'Hacim düşük veya belirsiz')
    if depth is None:missing.append('order book');add(20,'Kademe verisi yok')
    else:
        if depth['spread_bps']>5:add(20,'Spread geniş')
        if depth['imbalance'] is None:missing.append('book coverage');add(10,'Kademe likiditesi veya kapsamı yetersiz')
        elif (frame['direction']=='bullish' and depth['imbalance']<-.35) or (frame['direction']=='bearish' and depth['imbalance']>.35):add(15,'Kademe baskısı trende ters')
    if any(n.get('priority')=='high' and n.get('age_hours',999)<6 for n in news):add(20,'Yakın zamanda yüksek öncelikli haber başlığı')
    if missing:add(20,'Eksik veri: '+', '.join(sorted(set(missing))))
    score=min(100,score)
    return dict(score=score,level='incomplete' if missing else 'high' if score>=60 else 'medium' if score>=30 else 'low',reasons=reasons,disclaimer='Uncalibrated heuristic, not probability or trade signal.')
