"""Independent BTC/USDT spot quote snapshots; not a consolidated executable book."""
from concurrent.futures import ThreadPoolExecutor,as_completed
from math import isfinite
from time import time

def quote(venue,bid,ask,stamp,received):
    b,a=float(bid),float(ask);ts=int(stamp) if stamp is not None else None
    if not all(isfinite(x) for x in (b,a)) or not 0<b<a:raise ValueError('invalid quote')
    if ts is not None and not -1000<=received-ts<=5000:raise ValueError('stale exchange timestamp')
    mid=(a+b)/2
    return dict(venue=venue,bid=b,ask=a,mid=mid,spread_bps=(a-b)/mid*10000,exchange_ms=ts,received_ms=received,
                timestamp_quality='exchange' if ts is not None else 'receipt_only')

def okx(get,clock):
    r=get('https://www.okx.com/api/v5/market/ticker',{'instId':'BTC-USDT'})
    if str(r.get('code'))!='0' or len(r.get('data',[]))!=1:raise ValueError('OKX response')
    q=r['data'][0]
    if q.get('instId')!='BTC-USDT' or q.get('instType')!='SPOT':raise ValueError('wrong instrument')
    return quote('OKX',q['bidPx'],q['askPx'],q['ts'],clock())

def bybit(get,clock):
    r=get('https://api.bybit.com/v5/market/tickers',{'category':'spot','symbol':'BTCUSDT'})
    if r.get('retCode')!=0 or r.get('result',{}).get('category')!='spot':raise ValueError('Bybit response')
    q=r['result']['list']
    if len(q)!=1 or q[0]['symbol']!='BTCUSDT':raise ValueError('wrong instrument')
    # Envelope server time is not a quote generation timestamp.
    return quote('Bybit',q[0]['bid1Price'],q[0]['ask1Price'],None,clock())

def binance(get,clock):
    r=get('https://data-api.binance.vision/api/v3/ticker/bookTicker',{'symbol':'BTCUSDT'})
    if r.get('symbol')!='BTCUSDT':raise ValueError('wrong instrument')
    return quote('Binance',r['bidPrice'],r['askPrice'],None,clock())

def collect(get,clock=lambda:int(time()*1000)):
    rows=[];errors={}
    with ThreadPoolExecutor(max_workers=3) as ex:
        work={ex.submit(fn,get,clock):name for name,fn in [('Binance',binance),('OKX',okx),('Bybit',bybit)]}
        for f in as_completed(work):
            try:rows.append(f.result())
            except Exception as e:errors[work[f]]=type(e).__name__
    return revalidate(dict(as_of_ms=clock(),quotes=rows,errors=errors),clock())

def revalidate(snapshot,now):
    rows=snapshot['quotes'];errors=dict(snapshot['errors']);valid=[]
    for r in rows:
        age=now-r['received_ms']
        if not 0<=age<=5000 or (r['exchange_ms'] is not None and now-r['exchange_ms']>5000):
            errors[r['venue']]='stale_at_collection'
        else:valid.append(r)
    valid.sort(key=lambda r:r['venue'])
    dispersion=None
    if len(valid)>=2 and max(r['received_ms'] for r in valid)-min(r['received_ms'] for r in valid)<=2000:
        mids=[r['mid'] for r in valid];dispersion=(max(mids)-min(mids))/(sum(mids)/len(mids))*10000
    return dict(as_of_ms=snapshot['as_of_ms'],quotes=valid,errors=errors,dispersion_bps=dispersion,
                scope='BTC/USDT spot REST snapshots; receipt-only timestamps do not prove simultaneous exchange quotes. Not executable arbitrage.')
