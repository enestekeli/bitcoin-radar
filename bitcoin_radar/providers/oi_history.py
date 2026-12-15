"""Historical open interest quantities, not directional long/short positions."""
from math import isfinite
from time import time
URL='https://fapi.binance.com/futures/data/openInterestHist'
STEP=300000
def parse_history(raw,now):
    if not isinstance(raw,list) or not raw:raise ValueError('empty OI history')
    rows=[]
    for r in raw:
        if r.get('symbol')!='BTCUSDT':raise ValueError('wrong instrument')
        ts=int(r['timestamp']);qty=float(r['sumOpenInterest']);value=float(r['sumOpenInterestValue'])
        if not all(isfinite(x) and x>=0 for x in (qty,value)) or not 0<=ts<=now:raise ValueError('invalid OI')
        rows.append(dict(t=ts,qty=qty,notional=value))
    rows.sort(key=lambda r:r['t'])
    if any(b['t']-a['t']!=STEP for a,b in zip(rows,rows[1:])):raise ValueError('OI gap or duplicate')
    latest=rows[-1]
    if now-latest['t']>STEP*3:raise ValueError('stale OI')
    changes={}
    for name,n in [('5m',1),('15m',3),('1h',12),('4h',48)]:
        old=rows[-n-1] if len(rows)>n else None
        changes[name]=(latest['qty']/old['qty']-1)*100 if old and old['qty']>0 else None
    return dict(as_of_ms=latest['t'],changes_pct=changes,points=rows[-49:],scope='Binance USD-M 5m OI quantity samples; no directional positioning inference')
def fetch(get):
    return parse_history(get(URL,{'symbol':'BTCUSDT','period':'5m','limit':49}),int(time()*1000))
