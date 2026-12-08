"""Independent read-only futures context; not a long/short signal."""
from math import isfinite
from time import time
from concurrent.futures import ThreadPoolExecutor
BASE='https://fapi.binance.com/fapi/v1/'

def parse(premium,oi,now_ms):
    if premium.get('symbol')!='BTCUSDT' or oi.get('symbol')!='BTCUSDT':raise ValueError('wrong symbol')
    for raw in (premium,oi):
        if not -5000<=now_ms-int(raw['time'])<=120000:raise ValueError('stale futures data')
    mark,index,rate,interest=map(float,(premium['markPrice'],premium['indexPrice'],premium['lastFundingRate'],oi['openInterest']))
    if not all(isfinite(x) for x in (mark,index,rate,interest)) or min(mark,index)<=0 or interest<0:raise ValueError('invalid futures data')
    return dict(mark_price=mark,index_price=index,basis_bps=(mark/index-1)*10000,last_funding_rate=rate,
                next_funding_ms=int(premium['nextFundingTime']),open_interest_btc=interest,
                open_interest_notional_estimate=interest*mark,source='Binance USD-M BTCUSDT perpetual',as_of_ms=now_ms,
                caveat='Funding and OI alone do not determine positioning direction.')

def fetch(get):
    with ThreadPoolExecutor(max_workers=2) as ex:
        a=ex.submit(get,BASE+'premiumIndex',{'symbol':'BTCUSDT'})
        b=ex.submit(get,BASE+'openInterest',{'symbol':'BTCUSDT'})
        return parse(a.result(),b.result(),int(time()*1000))
