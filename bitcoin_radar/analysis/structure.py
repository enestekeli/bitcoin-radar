"""Closed-candle structure heuristics; pivot recognition is delayed by radius."""
from statistics import median
from math import isfinite

def market_structure(rows, radius=3):
    if radius<1:raise ValueError('invalid radius')
    pivots=[]; events=[]; gaps=[]; blocks=[]; liquidity=[]
    active={'high':None,'low':None}; broken=set(); swept=set(); state='unknown'
    for i,c in enumerate(rows):
        j=i-radius
        atr=median([x['h']-x['l'] for x in rows[max(0,i-13):i+1]])
        if j>=radius:
            w=rows[j-radius:j+radius+1]
            for side,key in [('high','h'),('low','l')]:
                prices=[x[key] for x in w]; p=rows[j][key]
                if prices.count(p)==1 and p==(max(prices) if side=='high' else min(prices)):
                    pivot=dict(side=side,t=rows[j]['t'],confirmed_t=c['t'],price=p)
                    prev=active[side]
                    if prev and abs(p-prev['price'])<=atr*.2:
                        liquidity.append(dict(side=side,lower=min(p,prev['price']),upper=max(p,prev['price']),t=c['t'],origin_t=prev['t'],touched=False))
                    pivots.append(pivot);active[side]=pivot
        for g in gaps:
            if g['filled_t'] is None and g['t']<c['t']:
                if (g['side']=='bullish' and c['l']<=g['lower']) or (g['side']=='bearish' and c['h']>=g['upper']):g['filled_t']=c['t']
        for b in blocks:
            if b['invalidated_t'] is None and b['confirmed_t']<c['t']:
                if (b['side']=='bullish' and c['c']<b['lower']) or (b['side']=='bearish' and c['c']>b['upper']):b['invalidated_t']=c['t']
        for zone in liquidity:
            if zone['t']<c['t'] and (c['h']>zone['upper'] if zone['side']=='high' else c['l']<zone['lower']):zone['touched']=True
        for side,p in active.items():
            if not p:continue
            key=(side,p['t'])
            if key in broken:continue
            price=p['price']; bullish=side=='high'
            close_break=c['c']>price if bullish else c['c']<price
            wick_break=c['h']>price if bullish else c['l']<price
            direction='bullish' if bullish else 'bearish'
            if close_break:
                kind='CHOCH' if state not in ('unknown',direction) else 'BOS'
                events.append(dict(kind=kind,side=direction,t=c['t'],price=price,origin_t=p['t']))
                broken.add(key);state=direction
                for old in reversed(rows[max(0,i-12):i]):
                    if (bullish and old['c']<old['o']) or (not bullish and old['c']>old['o']):
                        blocks.append(dict(side=direction,lower=old['l'],upper=old['h'],t=old['t'],confirmed_t=c['t'],invalidated_t=None));break
            elif wick_break and key not in swept:
                events.append(dict(kind='SWEEP',side='bearish' if bullish else 'bullish',t=c['t'],price=price,origin_t=p['t']))
                swept.add(key)
        if i>=2:
            a=rows[i-2]
            if c['l']>a['h'] and c['l']-a['h']>=atr*.1:
                gaps.append(dict(side='bullish',lower=a['h'],upper=c['l'],t=c['t'],filled_t=None))
            elif c['h']<a['l'] and a['l']-c['h']>=atr*.1:
                gaps.append(dict(side='bearish',lower=c['h'],upper=a['l'],t=c['t'],filled_t=None))
    trendlines=[]
    for side in ('high','low'):
        pp=[p for p in pivots if p['side']==side]
        if len(pp)>=2:
            a,b=pp[-2:]
            trendlines.append(dict(side=side,t1=a['t'],p1=a['price'],t2=b['t'],p2=b['price'],confirmed_t=b['confirmed_t']))
    return dict(pivots=pivots[-40:],events=events[-30:],gaps=gaps[-30:],blocks=blocks[-20:],liquidity=liquidity[-20:],trendlines=trendlines,state=state)

def regime(rows, atr, strength):
    if len(rows)<40:return dict(name='unknown',efficiency=None,volatility_ratio=None)
    close=[x['c'] for x in rows]
    walk=sum(abs(b-a) for a,b in zip(close[-21:-1],close[-20:]))
    efficiency=abs(close[-1]-close[-21])/walk if walk else 0
    tr=[max(x['h']-x['l'],abs(x['h']-p['c']),abs(x['l']-p['c'])) for p,x in zip(rows,rows[1:])]
    baseline=median(tr[-40:-1]);ratio=atr/baseline if baseline else None
    name='volatile' if ratio is not None and ratio>1.8 else 'trending' if efficiency>=.45 and strength>=.7 else 'ranging' if efficiency<.25 else 'transition'
    return dict(name=name,efficiency=efficiency,volatility_ratio=ratio)
